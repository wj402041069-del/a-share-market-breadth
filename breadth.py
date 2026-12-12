#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A 股市场宽度（TradingView INDEX:S5TH 同类）—— 云端版，完全脱离本地行情客户端

主数据源（算均线宽度必须用逐股历史 + 复权，快照类 API 无法替代）:
  AKShare -> 东方财富
    stock_zh_a_hist_em(adjust="hfq")    逐只后复权日线主源（push2his；后复权序列连续，无需 gbbq）
    stock_zh_a_spot_em()                全市场代码清单主源（push2，境外偶发 WAF / 限流）
    index_zh_hist_em()                  沪深300 / 上证综指 / 创业板指日线主源

多源冗余（v3.12，主源失败才触发；详见 README 第九章第 22 条）:
  ① 代码清单（始终启用，低风险）
      stock_info_a_code_name()  → stock_zh_a_spot_sina() → stock_zh_a_spot_tx() → codes.txt
  ② 指数日线（始终启用，中低风险）
      index_zh_daily_sina()     → index_zh_daily_tx()
  ③ 逐股后复权历史（受 HIST_FALLBACK 开关控制，默认关闭！）
      stock_zh_a_hist_sina(hfq) → stock_zh_a_hist_tx(hfq)
      开启前必须先在 GitHub Actions 海外 runner 上跑 probe-sources.yml 验证可达性。
      每只股票整段历史只用一个源，禁止逐日拼接；混源时末端按共同覆盖率裁剪。
      ⚠ 替代源通常比东财晚 1 个交易日，且北交所部分新股历史不足会被 MA200 过滤。

辅助数据源（a-stock-api / Cloudflare Worker，云出口友好，仅做轻量补充，绝不当主源）:
    /api/market-breadth   当日涨跌家数 / 涨停 / 连板快照，用于幂等判断 + 结果页校验卡片

数据窗口: 近 5 年（约 1300 交易日）。每次运行重拉约 6.5 年历史重算，
因此不依赖历史 CSV 累积；CSV 滚动保留 1300 个交易日。
注意：历史宽度是用「当前股票池」回算的，早期存在幸存者偏差，见 README 第十一章。

存储治理（2~3 年无人维护）:
  - 不落盘逐股原始行情，只留聚合结果（无状态）
  - CSV 按日期合并去重、滚动保留 1300 个交易日；单文件 50 MB 护栏
  - docs/ 超过 500 MB 自动裁剪旧数据；有效样本低于下限拒绝覆盖已有结果
  - 依赖锁版本 + 上界；代码池三级链路 + 日期标记；补充源失败不阻塞主流程
  - 新上市 / 退市股票由每日在线快照自动纳入或剔除；代码池超过 7 天没刷新就禁止幂等跳过

用法:
    python breadth.py                                   # 全市场，约 10~20 分钟
    python breadth.py --limit 200 --codes-file codes.txt --out test-out --force --min-valid 100
    python breadth.py --out docs --force                 # 全量刷新
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import csv
import io
import json
import os


# 自建 Worker 鉴权：密钥只从环境变量读取，绝不写进代码或提交历史
def _worker_headers(extra=None):
    h = dict(extra or {})
    k = os.environ.get("A_STOCK_API_KEY", "")
    if k:
        h["X-API-Key"] = k
    return h

import socket
import sys
import time
import urllib.request
from collections import Counter
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

# 页面时间统一显示北京时间：GitHub Actions runner 是 UTC，直接用 datetime.now()
# 会让「生成于」在本地（北京）与云端（UTC）含义不一致，进而误判数据是否最新。
BJ_TZ = timezone(timedelta(hours=8))

try:
    import akshare as ak
except ImportError:
    sys.exit("缺少依赖，请先执行: pip install -r requirements.txt")

# --- 可调旋钮（改这里之前先读 README 第九章） ---------------------------------
MA_WINDOWS = (5, 20, 50, 200)
OUT_DAYS = 1300              # 图表最多展示的交易日（5 年 ≈ 1250）
MAX_CSV_ROWS = 1300          # CSV 滚动窗口（约 5 年）
LOOKBACK_DAYS = 2400         # 自然日，约 6.5 年，覆盖 5 年 + 200 日均线预热
CALENDAR_BARS = 1500         # 参与计算的交易日上限
MAX_WORKERS = 10             # 境外 runner 逐只请求慢
RETRY = 2
SOCKET_TIMEOUT = 12          # akshare 内部 requests 未设超时，境外会挂死
MIN_VALID = 1000             # 有效样本下限，低于此值拒绝覆盖
MIN_FETCH_RATIO = 0.80       # 逐股取数成功率下限（代码池 >= 1000 只时启用），防「部分成功」污染 5 年曲线
MAX_DIR_MB = 500
SINGLE_FILE_MB = 50
MIN_BARS = 51               # 进入计算所需最少日线（MA50 需 50 根 + 1）；改回 205 = 恢复「上市满 200 日才纳入」旧口径
POOL_MAX_AGE_DAYS = 7       # codes.txt 超过该自然日数未刷新就禁止幂等跳过（覆盖春节/国庆长假）
PCT_WINDOW = 250            # 默认：etf-lsi 归一化分位的滚动窗口（交易日）
PCT_WINDOW_5Y = MAX_CSV_ROWS  # 可选：图 2 可切换的 5 年全序列滚动窗口（交易日）
# --- Spread 三级分档（v3.15，改这里之前先读 README 第五章 5.6 与第十三章 v3.15）---
# 旧口径只有 SPREAD_BIG=25 一刀切（收敛 / 大劈叉），回测显示阈值应分档：
#   1300 日回测（指数 rank<30 & |Spread|<T → 未来 120 日，创业板指）：
#   T=10 → +16.8% / T=15 → +13.7% / T=25 → +12.4% / T=35 → +9.4% / 不过滤 → +3.2%（单调衰减）
# 因此新增 SPREAD_STRONG=10 作「强收敛」分界，SPREAD_BIG=25 保留为「大劈叉 / 禁买」分界，
# 两者互不替代：±SPREAD_BIG 仍是右轴虚线（大劈叉视觉基准），±SPREAD_STRONG 是新增内圈细虚线。
SPREAD_STRONG = 10          # |Spread| < 10 → 强收敛（高胜率档）
SPREAD_BIG = 25             # |Spread| 达到该值算「大劈叉」（禁用区）
# 指数百分位分档（百分位 = 近 5 年 percentile rank，不是 rolling min-max 归一化分位）
IDX_RANK_LOW = 20           # 偏低（最好 <20%）
IDX_RANK_OK = 30            # 可用上限（<30%）
IDX_RANK_INVALID = 40       # rank 回升至此线以上 → 本轮「买创业板」规则视为失效

# --- 多源冗余旋钮（v3.12，改这里之前先读 README 第九章第 22 条）--------------
# 逐股历史 fallback 默认关闭。代码清单层与指数层的备用源是「主源挂了才切」，
# 无口径风险，始终启用；但逐股后复权历史换源会改变复权基准 / 最新交易日，
# 必须先在 GitHub Actions 海外 runner 上跑 probe-sources.yml 确认可达，再置 1。
HIST_FALLBACK_ENV = os.environ.get("HIST_FALLBACK", "0") == "1"
FALLBACK_COVER_RATIO = 0.80  # 混源时「末端共同交易日」的最低股票覆盖率
POOL_MIN_COUNT = 5000        # 代码清单备用源少于此数视为上游异常，继续切下一源
HIST_MIN_BARS = MIN_BARS     # 备用源进入计算所需最少日线（与主源一致）

CODES_SNAPSHOT = "codes.txt"
AUX_API = "https://a-stock-api.wj4020410.workers.dev"
INDEXES = {
    "hs300": ("000300", "沪深300", "#e0972f"),
    "sse":   ("000001", "上证综指", "#2f6fd0"),
    "cyb":   ("399006", "创业板指", "#8a63d2"),
}

CSV_COLS = ["date", "n_stocks", "n_traded", "n_ma5", "n_ma20", "n_ma50", "n_ma200",
            "pct_above_5", "pct_above_20", "pct_above_50", "pct_above_200",
            "above_5", "above_20", "above_50", "above_200",
            "advancers", "decliners", "ad_diff", "mcclellan",
            "ema5_pct200", "ema_long_pct200"]


# ----------------------------------------------------------------------------
# 小工具
# ----------------------------------------------------------------------------
def atomic_write(path: str, text: str) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        f.write(text)
    os.replace(tmp, path)


def dir_size_mb(path: str) -> float:
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total / 1_000_000


def d2i(d) -> int:
    if hasattr(d, "year"):
        return d.year * 10000 + d.month * 100 + d.day
    return int(str(d).replace("-", "")[:8])


# ----------------------------------------------------------------------------
# 股票池：主源在线快照 → 备用源纯在市清单 → 仓库内带日期的 codes.txt
# 新上市 / 退市股票靠「每次运行重新拉清单」自动纳入或剔除。
# codes.txt 第一行写 # updated / source / count，read_codes_file 会跳过注释行。
# ----------------------------------------------------------------------------
def is_a_stock(code: str) -> bool:
    c = str(code).zfill(6)
    return c.startswith(("600", "601", "603", "605", "688", "689",
                         "000", "001", "002", "003", "300", "301",
                         "43", "83", "87", "92"))


def read_codes_file(path: str) -> list[str]:
    if not os.path.isfile(path):
        return []
    with open(path, encoding="utf-8") as f:
        return sorted({ln.strip().zfill(6) for ln in f
                       if ln.strip() and ln.strip()[:1].isdigit() and is_a_stock(ln.strip())})


def read_codes_meta(path: str) -> dict:
    """读 codes.txt 头部注释，用于判断代码池是否陈旧。"""
    meta: dict = {"updated": "", "source": "", "count": 0, "stale_days": None}
    if not os.path.isfile(path):
        return meta
    with open(path, encoding="utf-8") as f:
        first = f.readline().strip()
    if first.startswith("#"):
        for part in first.lstrip("# ").split("|"):
            k, _, v = part.partition(":")
            k, v = k.strip(), v.strip()
            if k == "count" and v.isdigit():
                meta[k] = int(v)
            elif k in ("updated", "source"):
                meta[k] = v
    if meta["updated"]:
        try:
            d = datetime.strptime(meta["updated"], "%Y-%m-%d")
            meta["stale_days"] = max(0, (datetime.now() - d).days)
        except ValueError:
            pass
    return meta


def write_codes_snapshot(codes: list[str], source: str) -> dict:
    stamp = datetime.now().strftime("%Y-%m-%d")
    header = f"# updated: {stamp} | source: {source} | count: {len(codes)}\n"
    atomic_write(CODES_SNAPSHOT, header + "\n".join(codes) + "\n")
    return {"updated": stamp, "source": source, "count": len(codes), "stale_days": 0}


def _clean_pool(values, min_count: int, label: str) -> list[str]:
    """把各清单源的代码列统一成 6 位纯数字；新浪 / 腾讯现货源带 sh/sz/bj 前缀。"""
    out: set[str] = set()
    for v in values:
        s = str(v).strip().lower()
        if s[:2] in ("sh", "sz", "bj"):
            s = s[2:]
        s = s.zfill(6)
        if is_a_stock(s):
            out.add(s)
    codes = sorted(out)
    if len(codes) < min_count:
        raise RuntimeError(f"{label} 只有 {len(codes)} 只（下限 {min_count}），疑似上游异常")
    return codes


# 代码清单四级链路：东财 push2 → 新浪清单 → 新浪现货 → 腾讯现货 → codes.txt
# 后三级都不是东财系，专门用来应对 11-12 那种「push2 整体风控」。
POOL_SOURCES = [
    ("主源 push2", "online", 3000,
     lambda: ak.stock_zh_a_spot_em()["代码"]),
    ("备用源 stock_info_a_code_name", "backup", POOL_MIN_COUNT,
     lambda: ak.stock_info_a_code_name()["code"]),
    ("备用源 新浪 stock_zh_a_spot_sina", "backup:sina", POOL_MIN_COUNT,
     lambda: ak.stock_zh_a_spot_sina()["代码"]),
    ("备用源 腾讯 stock_zh_a_spot_tx", "backup:tx", POOL_MIN_COUNT,
     lambda: ak.stock_zh_a_spot_tx()["code"]),
]


def get_codes(limit: int, codes_file: str | None) -> tuple[list[str], dict]:
    if codes_file:
        codes = read_codes_file(codes_file)
        if not codes:
            sys.exit(f"自定义股票池为空或不存在: {codes_file}")
        print(f"[1/6] 自定义股票池 {len(codes)} 只（{codes_file}）", flush=True)
        meta = {"updated": datetime.now().strftime("%Y-%m-%d"), "source": "custom",
                "count": len(codes), "stale_days": 0}
        return (codes[:limit] if limit else codes), meta

    print(f"[1/6] 拉取全市场 A 股代码清单（{len(POOL_SOURCES)} 级链路，主源 push2）...", flush=True)
    for label, source, min_count, fn in POOL_SOURCES:
        try:
            codes = _clean_pool(fn(), min_count, label)
        except Exception as e:
            print(f"  [pool] {label} 失败（{type(e).__name__}: {str(e)[:80]}），切下一源 ...", flush=True)
            continue
        meta = write_codes_snapshot(codes, source)
        print(f"[1/6] {label} → A 股正股 {len(codes)} 只；已刷新 {CODES_SNAPSHOT}", flush=True)
        return (codes[:limit] if limit else codes), meta

    # 兜底：仓库内快照。不刷新日期，让陈旧度可见，并由幂等保护强制持续重试
    print(f"  [pool] 全部在线清单源失败，回退 {CODES_SNAPSHOT}", flush=True)
    codes = read_codes_file(CODES_SNAPSHOT)
    if not codes:
        sys.exit("清单四级链路（东财/新浪/腾讯/codes.txt）全部不可用，本次不覆盖已有结果")
    meta = read_codes_meta(CODES_SNAPSHOT)
    meta["source"] = "fallback:" + (meta["source"] or "unknown")
    meta["count"] = len(codes)
    print(f"[1/6] ⚠️ 兜底 {CODES_SNAPSHOT}：{len(codes)} 只，快照日期 "
          f"{meta['updated'] or '未知'}，已 {meta['stale_days']} 天未刷新", flush=True)
    return (codes[:limit] if limit else codes), meta


# ----------------------------------------------------------------------------
# 辅助源（可选）+ 指数日线
# ----------------------------------------------------------------------------
def fetch_aux(timeout: int = 12) -> dict | None:
    try:
        req = urllib.request.Request(AUX_API + "/api/market-breadth",
                                     headers=_worker_headers({"User-Agent": "market-breadth-ci"}))
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.load(r)
        if not d.get("total"):
            return None
        return {k: d.get(k) for k in ("date", "up", "down", "flat", "total",
                                      "limit_up", "limit_down", "max_streak", "is_today")}
    except Exception as e:
        print(f"  [aux] 补充源不可用（{type(e).__name__}），跳过", flush=True)
        return None


INDEX_FALLBACK_SYMBOLS = {"hs300": "sh000300", "sse": "sh000001", "cyb": "sz399006"}


def _index_map(df, date_col: str, close_col: str, min_rows: int = 200) -> dict:
    if df is None or len(df) < min_rows or date_col not in df.columns or close_col not in df.columns:
        raise RuntimeError("返回行数过少或字段缺失")
    m = {d2i(d): float(c) for d, c in zip(df[date_col], df[close_col])
         if c == c and float(c) > 0}
    if len(m) < min_rows:
        raise RuntimeError("有效点位过少")
    return m


def fetch_indices(start: str, end: str) -> dict:
    """三级链路：东财 index_zh_hist_em → 新浪 index_zh_daily_sina → 腾讯 index_zh_daily_tx。
    主源成功时行为与旧版一致；只有主源挂了才切非东财源（实测点位一致，见 README 12.4-H）。"""
    out: dict = {}
    for key, (sym, name, _) in INDEXES.items():
        fsym = INDEX_FALLBACK_SYMBOLS.get(key, "sh" + sym)
        chain = [
            ("东财", lambda: _index_map(
                ak.index_zh_hist_em(symbol=sym, period="daily", start_date=start, end_date=end),
                "日期", "收盘")),
            ("新浪", lambda: _index_map(ak.index_zh_daily_sina(symbol=fsym), "date", "close")),
            ("腾讯", lambda: _index_map(
                ak.index_zh_daily_tx(symbol=fsym, start_date=start, end_date=end),
                "date", "close")),
        ]
        for label, fn in chain:
            try:
                out[key] = fn()
                print(f"  指数 {name}({sym})：{len(out[key])} 根日线（{label}）", flush=True)
                break
            except Exception as e:
                print(f"  指数 {name} {label}源失败（{type(e).__name__}: {str(e)[:60]}），切下一源", flush=True)
                time.sleep(0.5)
        else:
            print(f"  指数 {name} 三级链路全挂，该曲线留空", flush=True)
    return out


def align_index(calendar: list[int], mapping: dict | None) -> list | None:
    if not mapping:
        return None
    out, last = [], None
    for d in calendar:
        v = mapping.get(d, last)
        if v is not None:
            last = v
        out.append(None if v is None else round(float(v), 2))
    return out


# ----------------------------------------------------------------------------
# 逐股历史
# ----------------------------------------------------------------------------
def _prefixed(code: str) -> str:
    """6 位代码 → 新浪 / 腾讯要求的 sh/sz/bj 前缀形式。"""
    c = str(code).zfill(6)
    if c[0] in "56":
        return "sh" + c
    if c[0] in "0123":
        return "sz" + c
    return "bj" + c          # 43/83/87/92 → 北交所（bj920xxx 已验证可用）


def _hist_frame(df, date_col: str, close_col: str):
    """把备用源日线标准化成主源同款 DataFrame[['日期','收盘']]，日期统一 YYYYMMDD。
    d2i() 同时兼容 '2026-11-11' 与 '20261111'，所以 compute() 无需改动。"""
    if df is None or len(df) < HIST_MIN_BARS:
        return None
    if date_col not in df.columns or close_col not in df.columns:
        return None
    ds = df[date_col].astype(str).str.replace("-", "", regex=False).str[:8]
    cl = pd.to_numeric(df[close_col], errors="coerce")
    out = pd.DataFrame({"日期": ds.to_numpy(), "收盘": cl.to_numpy()})
    out = out[(out["收盘"] > 0) & out["日期"].str.fullmatch(r"\d{8}")]
    out = out.dropna().sort_values("日期").drop_duplicates("日期", keep="last")
    return out[["日期", "收盘"]].reset_index(drop=True) if len(out) >= HIST_MIN_BARS else None


def _fetch_fallback(code: str, start: str, end: str):
    """整段同源：主源失败后，这只股票的全部历史只用一个备用源，绝不逐日拼接。"""
    sym = _prefixed(code)
    sources = (
        ("sina", lambda: ak.stock_zh_a_hist_sina(symbol=sym, period="daily",
                                                 start_date=start, end_date=end,
                                                 adjust="hfq")),
        ("tx", lambda: ak.stock_zh_a_hist_tx(symbol=sym, start_date=start,
                                             end_date=end, adjust="hfq")),
    )
    for label, fn in sources:
        for attempt in range(RETRY):
            try:
                f = _hist_frame(fn(), "date", "close")
                if f is not None:
                    return f, label
                break                     # 有返回但行数不足，不必重试，直接试下一源
            except Exception:
                time.sleep(0.5 * (attempt + 1))
    return None, ""


def fetch_one(code: str, start: str, end: str, use_fallback: bool = False):
    # 主源：与 v3.11 逐字一致，保证 HIST_FALLBACK 关闭时行为完全等价
    for attempt in range(RETRY):
        try:
            df = ak.stock_zh_a_hist_em(symbol=code, period="daily",
                                       start_date=start, end_date=end, adjust="hfq")
            if df is None or len(df) < MIN_BARS or "收盘" not in df.columns:
                break
            # 只留两列：5 年窗口下 5900 只全字段会吃掉近 1 GB 内存
            return code, df[["日期", "收盘"]].copy(), "em"
        except Exception:
            time.sleep(0.5 * (attempt + 1))
    if not use_fallback:
        return code, None, ""
    f, label = _fetch_fallback(code, start, end)
    return code, f, label


def _warmup_fallback_engine(start: str, end: str) -> bool:
    """v3.19：进线程池之前，在主线程里串行预热一次新浪日线接口。

    根因（README 第十三章 v3.18 / v3.19）：akshare 的 stock_zh_a_hist_sina()
    每次调用都会 new 一个 py_mini_racer.MiniRacer()，而 V8 的 configurable pool
    是**进程级单例**。并发 10 个线程同时首次初始化时会命中
        [FATAL:partition_address_space.cc] Check failed: !IsConfigurablePoolInitialized()
    直接被 abort（日志里表现为 Segmentation fault / exit 139），
    连第一条「历史日线 500/N」进度都来不及打，护栏文案也无从输出。
    历史上 2026-11-24 / 11-25 / 12-01 / 12-07 / 12-11 共 5 次即此因。

    这里只做「把首次初始化串行化」这一件事：先单线程调一次同一接口，
    让 V8 池在本线程完成初始化；此后线程池里的并发构造才走「已初始化」路径。
    失败（网络抖动 / 接口改名）一律不阻断主流程，仅影响崩溃概率，不影响口径。
    """
    try:
        import py_mini_racer  # noqa: F401  仅确认依赖在位
    except Exception:
        return False
    sym = _prefixed("000001")        # 平安银行，历史最长且必在代码池内
    for attempt in range(2):
        try:
            ak.stock_zh_a_hist_sina(symbol=sym, period="daily",
                                    start_date=start, end_date=end, adjust="hfq")
            return True
        except Exception:
            time.sleep(0.5 * (attempt + 1))
    return False


def fetch_all(codes: list[str], start: str, end: str,
              use_fallback: bool = False) -> tuple[dict, dict]:
    out: dict = {}
    stats: dict = {"em": 0, "sina": 0, "tx": 0, "none": 0}
    if use_fallback:
        # 只有启用逐股备用源时才可能调用新浪 → 只在这条路径上预热，主源路径零开销
        ok = _warmup_fallback_engine(start, end)
        print("[warmup] MiniRacer/V8 主线程预热："
              + ("OK" if ok else "FAIL（不阻断，仅降低并发初始化崩溃概率）"), flush=True)
    with cf.ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = [ex.submit(fetch_one, c, start, end, use_fallback) for c in codes]
        for i, fu in enumerate(cf.as_completed(futs), 1):
            code, df, src = fu.result()
            if df is not None:
                out[code] = df
                stats[src] = stats.get(src, 0) + 1
            else:
                stats["none"] += 1
            if i % 500 == 0 or i == len(codes):
                extra = (f"（源分布 东财 {stats['em']} / 新浪 {stats['sina']} / 腾讯 {stats['tx']}）"
                         if use_fallback else "")
                print(f"  历史日线 {i}/{len(codes)}，成功 {len(out)}{extra}", flush=True)
    return out, stats


def trim_to_common_last(data: dict,
                        ratio: float = FALLBACK_COVER_RATIO) -> tuple[dict, int | None]:
    """混源时把末端截到「≥ ratio 的股票都覆盖」的最近交易日。

    替代源通常比东财晚 1 个交易日；若 50% 股票来自东财、50% 来自新浪，
    compute() 的 30% 日历阈值会让最新一日只算到一半样本 → 曲线末端假跳水。
    统一裁剪后所有股票在同一天结束，宽度口径才可比。
    """
    if not data:
        return data, None
    lasts = np.array([d2i(str(df["日期"].iloc[-1])) for df in data.values()], dtype=np.int64)
    cut = int(lasts.min())
    for d in sorted({int(x) for x in lasts}, reverse=True):
        if float((lasts >= d).mean()) >= ratio:
            cut = d
            break
    if int(lasts.max()) == cut:
        return data, cut                     # 无需裁剪
    changed = 0
    for code, df in list(data.items()):
        mask = df["日期"].map(lambda x: d2i(x) <= cut)
        if not bool(mask.all()):
            data[code] = df[mask].reset_index(drop=True)
            changed += 1
    print(f"  [mix] 末端共同交易日裁剪至 {cut}（覆盖率 ≥{ratio:.0%}），"
          f"修剪 {changed} 只股票", flush=True)
    return data, cut


# ----------------------------------------------------------------------------
# 计算
# ----------------------------------------------------------------------------
def rolling_minmax_pct(values: list, window: int = PCT_WINDOW) -> list:
    """etf-lsi 口径的归一化分位：每个点取「自己 + 之前 window-1 个交易日」的
    极值做 min-max 映射到 0-100。滚动窗口保证 5 年曲线近端不会被远端极值压平，
    且不随图表缩放窗口变化（口径不漂移）。"""
    out: list = []
    for i, v in enumerate(values):
        if v is None:
            out.append(None)
            continue
        seg = [x for x in values[max(0, i - window + 1):i + 1] if x is not None]
        if not seg:
            out.append(None)
            continue
        mn, mx = min(seg), max(seg)
        out.append(50.0 if mx == mn else round((v - mn) / (mx - mn) * 100.0, 2))
    return out


def rolling_mean(x: np.ndarray, n: int) -> np.ndarray:
    c = np.concatenate(([0.0], np.cumsum(x)))
    out = np.full(len(x), np.nan)
    if len(x) >= n:
        out[n - 1:] = (c[n:] - c[:-n]) / n
    return out


def ema(x: np.ndarray, n: int) -> np.ndarray:
    a = 2.0 / (n + 1.0)
    out = np.empty(len(x))
    out[0] = x[0]
    for i in range(1, len(x)):
        out[i] = a * x[i] + (1 - a) * out[i - 1]
    return out


def compute(data: dict, idx_maps: dict) -> dict:
    freq: Counter = Counter()
    for df in data.values():
        freq.update(d2i(d) for d in df["日期"])
    threshold = max(20, int(len(data) * 0.30))
    calendar = sorted(d for d, c in freq.items() if c >= threshold)[-CALENDAR_BARS:]
    T = len(calendar)
    ci = {d: i for i, d in enumerate(calendar)}
    print(f"[4/6] 交易日历 {T} 天：{calendar[0]} ~ {calendar[-1]}", flush=True)

    N = len(data)
    valid = np.zeros((N, T), dtype=bool)
    ready = {n: np.zeros((N, T), dtype=bool) for n in MA_WINDOWS}
    above = {n: np.zeros((N, T), dtype=bool) for n in MA_WINDOWS}
    is_up = np.zeros((N, T), dtype=bool)
    is_down = np.zeros((N, T), dtype=bool)
    kept = 0

    for row, (_, df) in enumerate(data.items()):
        ds = np.array([d2i(d) for d in df["日期"]], dtype=np.int64)
        cl = df["收盘"].astype(float).to_numpy()
        pos = np.array([ci.get(int(d), -1) for d in ds], dtype=int)
        sel = (pos >= 0) & (cl > 0)
        cl, pos = cl[sel], pos[sel]
        if len(cl) < MIN_BARS:
            continue
        valid[row, pos] = True
        for n in MA_WINDOWS:
            ma = rolling_mean(cl, n)
            ok = np.isfinite(ma)
            ready[n][row, pos] = ok
            above[n][row, pos] = ok & (cl > ma)
        chg = np.diff(cl, prepend=cl[0])
        is_up[row, pos] = chg > 0
        is_down[row, pos] = chg < 0
        kept += 1

    all_rows = []
    for t in range(T):
        d = calendar[t]
        rec = {
            "date": f"{d // 10000:04d}-{d // 100 % 100:02d}-{d % 100:02d}",
            "n_traded": int(valid[:, t].sum()),
            "advancers": int((valid[:, t] & is_up[:, t]).sum()),
            "decliners": int((valid[:, t] & is_down[:, t]).sum()),
        }
        for w in MA_WINDOWS:
            n = int((valid[:, t] & ready[w][:, t]).sum())
            hits = int((valid[:, t] & above[w][:, t]).sum())
            rec[f"n_ma{w}"] = n
            rec[f"above_{w}"] = hits
            rec[f"pct_above_{w}"] = round(100.0 * hits / n, 2) if n else None
        rec["n_stocks"] = rec["n_ma200"]
        all_rows.append(rec)

    used = [t for t, r in enumerate(all_rows) if r["pct_above_200"] is not None][-OUT_DAYS:]
    rows = [all_rows[t] for t in used]
    for r in rows:
        r["ad_diff"] = r["advancers"] - r["decliners"]
    p200 = np.array([float(r["pct_above_200"]) for r in rows])
    net = np.array([float(r["ad_diff"]) for r in rows])
    e5 = ema(p200, 5)
    elong = ema(p200, 200 if len(rows) >= 200 else max(5, len(rows) // 3))
    mc = ema(net, 19) - ema(net, 39)
    for i, r in enumerate(rows):
        r["ema5_pct200"] = round(float(e5[i]), 2)
        r["ema_long_pct200"] = round(float(elong[i]), 2)
        r["mcclellan"] = round(float(mc[i]), 1)

    indices = {}
    for key in INDEXES:
        s = align_index(calendar, idx_maps.get(key))
        if s:
            indices[key] = [s[t] for t in used]

    p200_raw = [float(r["pct_above_200"]) if r["pct_above_200"] is not None else None
                for r in rows]
    return {"rows": rows, "n_valid": kept, "n_fetched": len(data),
            "calendar_days": T, "used_days": len(rows),
            "indices": indices,
            "p200_pct": rolling_minmax_pct(p200_raw),
            "index_pct": {k: rolling_minmax_pct(v) for k, v in indices.items()},
            "p200_pct_5y": rolling_minmax_pct(p200_raw, window=PCT_WINDOW_5Y),
            "index_pct_5y": {k: rolling_minmax_pct(v, window=PCT_WINDOW_5Y)
                             for k, v in indices.items()},
            "p200_values": p200_raw,
            "index_names": {k: v[1] for k, v in INDEXES.items()},
            "index_colors": {k: v[2] for k, v in INDEXES.items()},
            "latest": rows[-1]["date"] if rows else "",
            "generated_at": datetime.now(BJ_TZ).strftime("%Y-%m-%d %H:%M")}


# ----------------------------------------------------------------------------
# 存储治理
# ----------------------------------------------------------------------------
def load_existing_rows(path: str) -> dict:
    if not os.path.isfile(path):
        return {}
    try:
        with open(path, encoding="utf-8-sig") as f:
            return {r["date"]: r for r in csv.DictReader(f) if r.get("date")}
    except Exception:
        return {}


def merge_rows(existing: dict, new: list, max_rows: int) -> list:
    merged = dict(existing)
    for r in new:
        merged[r["date"]] = r
    return [merged[k] for k in sorted(merged)][-max_rows:]


def housekeeping(out_dir: str, max_mb: float, max_rows: int) -> list[str]:
    notes: list[str] = []
    for root, _, files in os.walk(out_dir):
        for name in files:
            fp = os.path.join(root, name)
            mb = os.path.getsize(fp) / 1_000_000
            if mb > SINGLE_FILE_MB:
                raise RuntimeError(f"单文件超过 {SINGLE_FILE_MB} MB 护栏: {fp} ({mb:.1f} MB)")
    csv_path = os.path.join(out_dir, "breadth.csv")
    rows = load_existing_rows(csv_path)
    if len(rows) > max_rows:
        write_csv([rows[k] for k in sorted(rows)][-max_rows:], csv_path)
        notes.append(f"CSV 裁剪到最近 {max_rows} 个交易日（原 {len(rows)} 行）")
    if dir_size_mb(out_dir) > max_mb:
        snap = os.path.join(out_dir, "snapshots")
        if os.path.isdir(snap):
            for fp in sorted((os.path.join(snap, f) for f in os.listdir(snap)), key=os.path.getmtime):
                if dir_size_mb(out_dir) <= max_mb * 0.8:
                    break
                os.remove(fp)
                notes.append(f"清理旧快照 {os.path.basename(fp)}")
        rows = load_existing_rows(csv_path)
        if dir_size_mb(out_dir) > max_mb and len(rows) > 365:
            write_csv([rows[k] for k in sorted(rows)][-365:], csv_path)
            notes.append("体积超阈值，CSV 进一步裁剪到 365 天")
    notes.append(f"{out_dir}/ 当前 {dir_size_mb(out_dir):.2f} MB（阈值 {max_mb:.0f} MB）")
    return notes


def write_csv(rows: list, path: str) -> None:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=CSV_COLS, extrasaction="ignore")
    w.writeheader()
    w.writerows(rows)
    atomic_write(path, buf.getvalue())


# ----------------------------------------------------------------------------
# HTML（纯字符串模板 + 唯一占位符替换，避免 f-string 大括号转义事故）
# ----------------------------------------------------------------------------
HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-title" content="A股宽度">
<meta name="theme-color" content="#f7f8fa">
<title>A 股市场宽度 · S5TH 云端版</title>
<script src="https://cdn.jsdelivr.net/npm/echarts@5/dist/echarts.min.js"></script>
<style>
:root{--bg:#f7f8fa;--card:#fff;--line:#e6e9ef;--txt:#1f2733;--muted:#6b7688}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--txt);font:14px/1.6 -apple-system,"Segoe UI","Microsoft YaHei",sans-serif}
.wrap{max-width:1180px;margin:0 auto;padding:28px 20px 60px}
h1{font-size:25px;margin:0 0 6px}h2{font-size:17px;margin:30px 0 10px}
.headrow{display:flex;align-items:center;justify-content:space-between;gap:14px;flex-wrap:wrap;margin-bottom:6px}
.headrow h1{margin:0}
.datebadge{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:8px 14px;white-space:nowrap}
.dbtop{font-size:12px;color:var(--muted)}
.dbtop b{display:inline-block;margin-left:5px;font-size:17px;color:var(--txt);letter-spacing:.3px;vertical-align:-1px}
.dbweek{font-size:11px;color:var(--muted);margin-left:6px}
.dbsub{font-size:11px;color:var(--muted);margin-top:2px}
.freshtag{display:inline-block;margin-left:9px;padding:1px 8px;border-radius:10px;font-size:11px;font-weight:600;background:#eef7f0;color:#235c3a;border:1px solid #cfe6d6;vertical-align:2px}
.freshtag.stale{background:#fff4e8;border-color:#f0cfa4;color:#8a5218}
.stalebanner{display:none;margin:0 0 14px;padding:11px 14px;border-radius:10px;background:#fff1f0;border:1px solid #f3b4ad;color:#a3332b;font-size:13px;font-weight:600;line-height:1.7}
.stalebanner.show{display:block}
.lead{color:var(--muted);margin:0 0 16px;font-size:13px}
.cards{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin:16px 0}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:14px 16px}
.lab{color:var(--muted);font-size:12px}.val{font-size:28px;font-weight:650;line-height:1.25}.val span{font-size:14px;margin-left:2px}
.sub{color:var(--muted);font-size:12px}
.aux{background:#eef4ff;border:1px solid #cfe0f7;color:#284b7a;padding:9px 13px;border-radius:8px;font-size:13px;margin-bottom:10px}
.pool{background:#eef7f0;border:1px solid #cfe6d6;color:#235c3a;padding:9px 13px;border-radius:8px;font-size:13px;margin-bottom:10px}
.pool.warn{background:#fff4e8;border-color:#f0cfa4;color:#8a5218}
.pctband{background:linear-gradient(90deg,#fff 0%,#f6f9fd 100%);border:1px solid var(--line);border-left:4px solid #2f6fd0;border-radius:10px;padding:13px 18px;margin:14px 0 6px}
.pbtitle{font-size:12px;color:var(--muted);margin-bottom:5px}
.pbrow{display:flex;align-items:center;gap:22px;flex-wrap:wrap}
.pbbig{font-size:38px;font-weight:700;line-height:1;color:#2f6fd0}
.pbbig span{font-size:16px;margin-left:2px;font-weight:600}
.pbdesc{font-size:13px;line-height:1.7}
.pbdesc span{color:var(--muted);font-size:12px}
.pbbar{height:7px;background:#e9edf3;border-radius:4px;margin-top:11px;overflow:hidden}
.pbbar i{display:block;height:100%;background:linear-gradient(90deg,#1f9d6b 0%,#e0972f 50%,#d64545 100%)}
.spread-note{color:var(--muted);font-size:12px;margin:-6px 0 12px}
.ctl{display:flex;flex-wrap:wrap;align-items:center;gap:7px;margin:10px 0 14px;font-size:12px;color:var(--muted)}
.ctl b{color:var(--txt);font-weight:600;margin-left:6px}
.ctl button{background:#fff;border:1px solid #d8dde6;color:#1f2733;border-radius:6px;padding:5px 11px;cursor:pointer;font-size:12px}
.ctl button:hover{border-color:#2f6fd0;color:#2f6fd0}
.ctl button.on{background:#2f6fd0;border-color:#2f6fd0;color:#fff}
.hint{margin-left:auto;font-size:11px;color:#8a93a3}
.ctl2{margin:-4px 0 10px}
.pcthint{font-size:11px;color:#8a93a3;margin-left:2px}
.panel{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:14px;margin-bottom:16px}
#main{height:420px}#idx_sse,#idx_hs300,#idx_cyb{height:300px}
h3{font-size:15px;margin:18px 0 6px;color:#1f2733}
.idxwrap{margin-bottom:6px}
.guid{color:#6b7688;font-size:12.5px;margin:0 0 8px;line-height:1.7;background:#f3f6fb;border:1px solid #e3e9f2;border-left:3px solid #2f6fd0;border-radius:8px;padding:8px 12px}
.guidebox{background:#fff;border:1px solid var(--line);border-left:4px solid #e0972f;border-radius:10px;padding:13px 18px;margin:14px 0 6px}
.gtitle{font-size:13px;font-weight:600;color:#1f2733;margin-bottom:6px}
.gbody p{margin:5px 0;font-size:12.5px;line-height:1.75;color:#3a4250}
.gbody b{color:#1f2733}
.idxcards{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin:12px 0}
.idxcard{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:13px 15px}
.ilab{color:var(--muted);font-size:12px}.ival{font-size:26px;font-weight:650;line-height:1.2;margin-top:3px}.ival span{font-size:13px;margin-left:2px}
.isub{color:var(--muted);font-size:11.5px;margin-top:2px}
.ibar{height:6px;background:#e9edf3;border-radius:4px;margin-top:9px;overflow:hidden}.ibar i{display:block;height:100%;background:linear-gradient(90deg,#1f9d6b 0%,#e0972f 50%,#d64545 100%)}
.iwarn{font-size:11.5px;color:#5a6473;margin-top:8px;padding-top:7px;border-top:1px dashed #e3e7ee;line-height:1.65}
.iwarn b{color:#1f2733}
.verdict{background:#fff;border:1px solid var(--line);border-left:5px solid #8a93a3;border-radius:10px;padding:14px 18px;margin:14px 0}
.verdict.v-green{border-left-color:#1f9d6b}.verdict.v-amber{border-left-color:#e0972f}.verdict.v-red{border-left-color:#d64545}.verdict.v-neutral{border-left-color:#8a93a3}
.vtag{display:inline-block;font-size:13px;font-weight:700;padding:3px 12px;border-radius:20px;margin-bottom:8px}
.v-green .vtag{background:#e9f7f0;color:#1f7a4d}.v-amber .vtag{background:#fdf0dc;color:#9a6212}.v-red .vtag{background:#fdeaea;color:#b23b3b}.v-neutral .vtag{background:#eef0f4;color:#5a6473}
.vhead{font-size:14px;font-weight:600;color:#1f2733;margin-bottom:3px}
.vsub{font-size:13px;color:#3a4250;margin-bottom:6px}
.vbody{font-size:12.5px;line-height:1.8;color:#3a4250}
.vmeta{font-size:11.5px;color:#8a93a3;margin-top:8px;border-top:1px dashed #e3e7ee;padding-top:7px}
select.ctlsel{border:1px solid #d8dde6;border-radius:6px;padding:5px 8px;background:#fff;color:#1f2733;font-size:12px;cursor:pointer}
table{width:100%;border-collapse:collapse;background:var(--card);font-size:12px}
th,td{padding:7px 9px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}
th{background:#f1f3f7;color:var(--muted);font-weight:600}th:first-child,td:first-child{text-align:left}
.src{color:var(--muted);font-size:12px;margin-top:20px;border-top:1px solid var(--line);padding-top:12px}
code{background:#eef1f6;padding:1px 5px;border-radius:4px;font-size:12px}
@media(max-width:760px){.cards{grid-template-columns:repeat(2,1fr)}.wrap{padding:18px 12px 40px}.hint,.pcthint{display:none}#main{height:360px}#idx_sse,#idx_hs300,#idx_cyb{height:260px}.pbbig{font-size:30px}.headrow{align-items:flex-start}.datebadge{white-space:normal}.dbtop b{font-size:15px}.idxcards{grid-template-columns:repeat(1,1fr)}}
</style></head><body><div class="wrap">
<div class="stalebanner" id="staleBanner"></div>
<div class="headrow">
  <h1>A 股市场宽度 · S5TH 云端版</h1>
  <div class="datebadge" id="dateBadge">
    <div class="dbtop">数据日期 <b>__LATEST__</b><span class="dbweek" id="dateWeek"></span><span class="freshtag" id="freshTag">—</span></div>
    <div class="dbsub">更新于 __GEN__（北京时间）· 每交易日 16:30 / 18:00 自动刷新</div>
  </div>
</div>
<p class="lead">等权口径：A 股中「后复权收盘价站上 N 日均线」的占比。近 5 年历史，由 GitHub Actions 每交易日自动计算；主图只保留中长期 MA50 / MA200，指数另开一图做归一化背离对比。</p>
<div class="cards">__CARDS__</div>
__PCTBAND__
__IDXCARD__
__GUIDE__
__VERDICT__
__POOL__
__AUX__
<h2>宽度曲线（中长期）</h2>
<div class="ctl">
  <b>区间</b>
  <button data-days="125">半年</button><button data-days="250">1 年</button>
  <button data-days="750">3 年</button><button data-days="1300" class="on">5 年</button>
  <b>图框</b><button id="sizeBtn">放大图框</button>
  <b>纵轴</b><button id="yBtn">纵轴自适应</button>
  <span class="hint">四图联动 · 鼠标滚轮缩放 · 拖动滑块平移 · 图例可勾选显隐</span>
</div>
<div class="panel"><div id="main"></div></div>
__IDXSECT__
<h2>最近 15 个交易日</h2>
<table><thead><tr><th>日期</th><th>样本数</th><th>&gt;MA5</th><th>&gt;MA20</th><th>&gt;MA50</th><th>&gt;MA200</th><th>上涨</th><th>下跌</th></tr></thead><tbody>__TRS__</tbody></table>
<div class="src">
主数据源：AKShare → 东方财富 <code>stock_zh_a_spot_em</code>（代码清单主源）→ <code>stock_info_a_code_name</code>（备用源）→ <code>codes.txt</code>（带日期兜底）+ <code>stock_zh_a_hist_em(adjust="hfq")</code>（逐只后复权日线）+ <code>index_zh_hist_em</code>（沪深300 / 上证综指 / 创业板指）。辅助校验：<code>a-stock-api /api/market-breadth</code> 当日快照（不参与均线计算）。<br>
数据截止 <b>__LATEST__</b>；成功取数 <b>__NFETCH__</b> 只、计入计算 <b>__NVALID__</b> 只、本次序列 <b>__NDAYS__</b> 个交易日。等权、含北交所/科创创业、ST 未单独剔除。股票池由每日在线清单自动纳入新股、剔除退市股；上市满 __MINBARS__ 根日线进入 MA5/20/50 宽度，满 200 根进入 MA200 宽度；停牌日不计入分母。<br>
归一化分位参照 <code>wj624/etf-lsi</code>：每个点取自身及之前 N 个交易日的极值做 min-max 映射到 0-100，N 默认 __PCTWIN5Y__（约 5 年全序列滚动，图 2 默认），可切换为 __PCTWINDOW__（250 日滚动）。两种都是「当日及之前」的滚动窗口，不使用未来极值，也不按图表缩放窗口重算；5 年周期看长期历史位置，但近端波动会被压平。Spread = MA200 占比分位 − 基准指数分位（−100 ~ +100），正红负绿；分三档：｜Spread｜ &lt; __SPREADSTRONG__ 为强收敛（可买）、__SPREADSTRONG__–__SPREADBIG__ 为弱收敛（谨慎小仓）、≥ __SPREADBIG__ 为大劈叉（禁买）；这是形状对比，不是收益率。头部百分位是「当前 MA200 占比在近 5 年序列中的 percentile rank」，与滚动归一化分位是两个不同指标；「指数百分位 &lt;30%」一律指卡片上的 percentile rank，不指归一化分位。<br>
⚠️ 5 年历史是用「当前股票池」回算的，早期存在幸存者偏差（当时未上市 / 现已退市的股票不在池内），越往前偏差越大，不可表述为「当时的真实全市场宽度」。<br>
CSV 滚动保留 __MAXROWS__ 个交易日；docs/ 超过 __MAXMB__ MB 自动裁剪。GitHub Actions 生成于 __GEN__（北京时间）；仅为公开数据统计结果，不构成投资建议。
</div>
</div>
<script>
var DATA = __PAYLOAD__;
var COLORS = {'50':'#e0972f','200':'#d64545'};
var IDX_KEYS = Object.keys(DATA.indices || {});
var rawMode = false, autoY = false, bigFrame = false;
var curStart = 0, curEnd = 100, pctWin = '5y';    // 默认 5 年全序列滚动窗口；'250' = 250 日滚动
var chart = null;
var idxCharts = [];        // [{key, el, chart}]
var curSpreadMap = {};     // key -> 当前 Spread 序列（供 tooltip）

function fmt(v, suffix) {
  return (v == null || isNaN(v)) ? '—' : (+v).toFixed(2) + (suffix || '');
}
function bounds(startPct, endPct) {
  var n = DATA.dates.length;
  var x = Math.max(0, Math.floor(startPct / 100 * (n - 1)));
  var y = Math.min(n - 1, Math.ceil(endPct / 100 * (n - 1)));
  if (y <= x) { y = Math.min(n - 1, x + 1); }
  return [x, y];
}
// 两套分位都由 Python 端用同一个 rolling_minmax_pct() 算好烤进 payload，
// 前端只切换「取哪一套」，绝不在浏览器里重算（防止口径漂移 / 前视偏差 / 缩放后重算）。
function curP200Pct(){ return pctWin === '5y' ? (DATA.p200Pct5y || []) : (DATA.p200Pct || []); }
function curIdxPct(k){
  var m = pctWin === '5y' ? (DATA.indexPct5y || {}) : (DATA.indexPct || {});
  return m[k] || [];
}
function pctWinLabel(){
  return pctWin === '5y'
    ? '滚动 ' + DATA.pctWindow5y + ' 个交易日（约 5 年）'
    : '滚动 ' + DATA.pctWindow + ' 个交易日';
}
function spreadArrayOf(k) {
  var a = curP200Pct(), b = curIdxPct(k);
  return a.map(function (v, i) {
    return (v == null || b[i] == null) ? null : +(v - b[i]).toFixed(2);
  });
}
// 默认（归一化视图）：沪深300 显示；MA200 占比分位 + 上证 / 创业板默认关闭。
// 原始走势视图（rawMode）下 MA200 占比默认显示（dft 见下方 rawMode 判断）。
// 用户手动勾选后以图表实例的真实 selected 为准（不依赖 legendselectchanged 事件，
// 因此无论点击图例还是脚本 dispatchAction 都能保留）。切换「分位 / 基准 100」
// 时 series 名称会变，这里按指数 key 在两套命名之间做映射，避免选择被重置。
function makeIdxLegend(chart, key) {
  var cur = {};
  try {
    if (chart) {
      var op = chart.getOption();
      if (op && op.legend && op.legend[0] && op.legend[0].selected) {
        cur = op.legend[0].selected || {};
      }
    }
  } catch (e) { cur = {}; }
  function pick(a, b, dft) {
    if (a in cur) return cur[a];
    if (b in cur) return cur[b];
    return dft;
  }
  var suffix = rawMode ? '（基准 100）' : ' 分位';
  var s = {};
  s[DATA.indexNames[key] + suffix] =
    pick(DATA.indexNames[key] + ' 分位', DATA.indexNames[key] + '（基准 100）', true);
  s[rawMode ? 'MA200 占比' : 'MA200 占比分位'] =
    pick('MA200 占比分位', 'MA200 占比', rawMode ? true : false);
  return s;
}
function originalIndexSeries(key, startPct, endPct) {
  var r = bounds(startPct, endPct), x = r[0], y = r[1];
  var arr = DATA.indices[key], base = null;
  for (var j = x; j <= y; j++) { if (arr[j] != null) { base = arr[j]; break; } }
  return {id:'idx_'+key, name: DATA.indexNames[key]+'（基准 100）', type:'line', yAxisIndex:1,
    data: arr.map(function(v){ return (v==null||!base)?null:+((v/base)*100).toFixed(2); }),
    showSymbol:false, smooth:true, connectNulls:true,
    lineStyle:{width:1.9,color:DATA.indexColors[key]}, itemStyle:{color:DATA.indexColors[key]}};
}
function pctSeriesFor(key) {
  var out = [{id:'p200pct', name:'MA200 占比分位', type:'line', yAxisIndex:0, z:6,
    data: curP200Pct(), showSymbol:false, smooth:true, connectNulls:true,
    lineStyle:{width:2.8,color:'#d64545'}, itemStyle:{color:'#d64545'}}];
  out.push({id:'idx_'+key, name: DATA.indexNames[key]+' 分位', type:'line', yAxisIndex:0, z:5,
    data: curIdxPct(key), showSymbol:false, smooth:true, connectNulls:true,
    lineStyle:{width:1.9,color:DATA.indexColors[key]}, itemStyle:{color:DATA.indexColors[key]}});
  return out;
}
function spreadSeriesFor(key, spread) {
  return [
    {name:'Spread 背景', type:'bar', yAxisIndex:1, z:1, data:spread, barWidth:'100%', silent:true,
     itemStyle:{color:function(p){
       if (p.value == null) return 'rgba(0,0,0,0)';
       return p.value >= 0 ? 'rgba(232,69,60,0.20)' : 'rgba(31,159,107,0.20)';
     }}},
    {name:'Spread', type:'line', yAxisIndex:1, z:2, data:spread, showSymbol:false,
     lineStyle:{width:1,color:'rgba(107,118,136,0.55)'}, itemStyle:{color:'#6b7688'},
     markLine:{silent:true, symbol:'none', label:{show:false},
       lineStyle:{type:'dashed',width:1,color:'#aab2c0'},
       data:[
         {yAxis:DATA.spreadStrong, lineStyle:{type:'dashed',width:1,color:'#b7dcc6'}},
         {yAxis:-DATA.spreadStrong, lineStyle:{type:'dashed',width:1,color:'#b7dcc6'}},
         {yAxis:DATA.spreadBig, lineStyle:{type:'dashed',width:1.4,color:'#aab2c0'}},
         {yAxis:-DATA.spreadBig, lineStyle:{type:'dashed',width:1.4,color:'#aab2c0'}},
         {yAxis:0,lineStyle:{color:'#c9ced8',width:1}}]}}
  ];
}
function rawSeriesFor(key, startPct, endPct) {
  var s = [{id:'p200raw', name:'MA200 占比', type:'line', yAxisIndex:0, z:6,
    data: DATA.p200Values, showSymbol:false, smooth:true, connectNulls:true,
    lineStyle:{width:2.8,color:'#d64545'}, itemStyle:{color:'#d64545'}}];
  return s.concat([originalIndexSeries(key, startPct, endPct)]);
}
function idxTooltipFor(key) {
  return function(ps) {
    if (!ps || !ps.length) return '';
    var i = ps[0].dataIndex, out = ['<b>'+DATA.dates[i]+'</b>'];
    out.push('<span style="color:#8a93a3">归一化窗口：'+pctWinLabel()+'</span>');
    out.push('MA200 占比：'+fmt(DATA.p200Values[i],'%')+'　分位：'+fmt(curP200Pct()[i]));
    out.push(DATA.indexNames[key]+'：'+fmt(DATA.indices[key][i])+'　分位：'+fmt(curIdxPct(key)[i]));
    var sp = (curSpreadMap[key] || [])[i];
    if (sp != null) {
      var col = sp >= 0 ? '#E8453C' : '#1FB37A';
      var sa = Math.abs(sp);
      var tag = sa < DATA.spreadStrong ? ' · 强收敛（可买档）'
              : (sa < DATA.spreadBig ? ' · 弱收敛（谨慎、小仓位）' : ' · 大劈叉（禁买）');
      out.push('<span style="color:'+col+'">Spread（vs '+DATA.indexNames[key]+'）：'+(sp>0?'+':'')+sp.toFixed(1)+tag+'</span>');
    }
    return out.join('<br>');
  };
}

function mainChart() {
  var el = document.getElementById('main');
  if (typeof echarts === 'undefined') { el.innerHTML='<p style="color:#6b7688">图表库未加载（离线），请查看下方数据表。</p>'; return; }
  chart = echarts.init(el);
  var names = {'50':'站上 50 日线','200':'站上 200 日线（S5TH 同类）'};
  var series = ['50','200'].map(function(k){
    return {name:names[k],type:'line',data:DATA.series[k],smooth:true,showSymbol:false,
      lineStyle:{width:k==='200'?2.8:1.8,color:COLORS[k]},itemStyle:{color:COLORS[k]}};
  });
  series.push({name:'MA200 占比长周期 EMA',type:'line',data:DATA.emaLong,smooth:true,
    showSymbol:false,lineStyle:{width:1.3,type:'dashed',color:'#8a93a3'},itemStyle:{color:'#8a93a3'}});
  chart.setOption({
    animation:false, tooltip:{trigger:'axis'},
    legend:{top:0,textStyle:{color:'#1f2733'},selected:{'站上 50 日线':false}},
    grid:{left:52,right:24,top:46,bottom:64},
    xAxis:{type:'category',data:DATA.dates,axisLabel:{color:'#6b7688'},axisLine:{lineStyle:{color:'#e6e9ef'}}},
    yAxis:{type:'value',name:'宽度 %',min:0,max:100,axisLabel:{formatter:'{value}%',color:'#6b7688'},splitLine:{lineStyle:{color:'#eef0f4'}}},
    dataZoom:[
      {type:'inside',xAxisIndex:0,zoomOnMouseWheel:true,moveOnMouseMove:true,moveOnMouseWheel:false},
      {type:'slider',xAxisIndex:0,bottom:12,height:20,borderColor:'#e6e9ef',fillerColor:'rgba(47,111,208,0.12)'}
    ],
    series:series
  });
  chart.on('dataZoom', function(p){
    var d = p.batch ? p.batch[0] : p;
    if (d && d.start != null) { curStart=d.start; curEnd=d.end; }
    if (rawMode && idxCharts.length) refreshAll();
  });
}

function buildIdxChart(cfg) {
  var el = document.getElementById(cfg.el);
  if (typeof echarts === 'undefined') { el.innerHTML='<p style="color:#6b7688">图表库未加载（离线），请查看下方数据表。</p>'; return; }
  var chart = echarts.init(el);
  var spread = spreadArrayOf(cfg.key);
  curSpreadMap[cfg.key] = spread;
  chart.setOption({
    animation:false, tooltip:{trigger:'axis',formatter:idxTooltipFor(cfg.key)},
    legend:{top:0,textStyle:{color:'#1f2733'},selected:makeIdxLegend(chart, cfg.key)},
    grid:{left:52,right:58,top:44,bottom:56},
    xAxis:{type:'category',data:DATA.dates,axisLabel:{color:'#6b7688'},axisLine:{lineStyle:{color:'#e6e9ef'}}},
    yAxis:[
      {type:'value',name:'分位 0-100',min:0,max:100,axisLabel:{color:'#6b7688'},splitLine:{lineStyle:{color:'#eef0f4'}}},
      {type:'value',name:'Spread',min:-100,max:100,position:'right',axisLabel:{color:'#9aa3b2'},splitLine:{show:false}}
    ],
    dataZoom:[
      {type:'inside',xAxisIndex:0,zoomOnMouseWheel:true,moveOnMouseMove:true,moveOnMouseWheel:false},
      {type:'slider',xAxisIndex:0,bottom:10,height:18,borderColor:'#e6e9ef',fillerColor:'rgba(47,111,208,0.12)'}
    ],
    series: pctSeriesFor(cfg.key).concat(spreadSeriesFor(cfg.key, spread))
  });
  cfg.chart = chart;
}

function refreshIdxChart(cfg) {
  var chart = cfg.chart; if (!chart) return;
  var sel = makeIdxLegend(chart, cfg.key);
  if (rawMode) {
    var spread = [];
    curSpreadMap[cfg.key] = spread;
    chart.setOption({legend:{selected:sel}, yAxis:[{},{name:'指数（基准 100）',min:'dataMin',max:'dataMax'}]});
    chart.setOption({series: rawSeriesFor(cfg.key, curStart, curEnd)}, {replaceMerge:['series']});
  } else {
    var spread = spreadArrayOf(cfg.key);
    curSpreadMap[cfg.key] = spread;
    chart.setOption({legend:{selected:sel}, yAxis:[{},{name:'Spread',min:-100,max:100}]});
    chart.setOption({series: pctSeriesFor(cfg.key).concat(spreadSeriesFor(cfg.key, spread))}, {replaceMerge:['series']});
  }
}
function refreshAll() { idxCharts.forEach(refreshIdxChart); }

function setRange(days) {
  var n = DATA.dates.length;
  var pct = Math.max(0, (n - days) / (n - 1) * 100);
  if (chart) chart.dispatchAction({type:'dataZoom', start:pct, end:100});
  curStart = pct; curEnd = 100;
  if (rawMode) refreshAll();
  document.querySelectorAll('.ctl button[data-days]').forEach(function (b) { b.classList.remove('on'); });
  var btn = document.querySelector('.ctl button[data-days="' + days + '"]');
  if (btn) btn.classList.add('on');
}

// 标题旁的新鲜度标签：用北京时间判断数据日期是否已是「应有」的最近交易日。
// 口径：北京 18:30（18:00 兜底 cron + 余量）之前期待上一工作日数据，之后期待当日数据；
// 周六日自动跳过。法定节假日 / 临时休市纯前端无法识别，故只给温和提示，
// 最终一律以徽章上显示的数据日期为准（tag.title 里也写明了这个边界）。
function pad2(n){ return n < 10 ? '0'+n : ''+n; }
function ymd(d){ return d.getFullYear()+'-'+pad2(d.getMonth()+1)+'-'+pad2(d.getDate()); }
function bjNow(){ return new Date(Date.now() + (480 + new Date().getTimezoneOffset())*60000); }
function markFreshness(){
  var tag = document.getElementById('freshTag');
  if (!tag) return;
  tag.className = 'freshtag';
  tag.title = '判断口径：北京时间 18:30 前期待上一工作日数据，之后期待当日数据，已跳过周末。法定节假日 / 临时休市不在判断范围内，请以数据日期为准。';
  var ds = DATA.dates || [];
  var banner = document.getElementById('staleBanner');
  if (!ds.length) {
    tag.textContent = '无数据'; tag.className = 'freshtag stale';
    if (banner) { banner.textContent = '⚠ 看板无数据，请检查数据源与仓库 Actions。'; banner.className = 'stalebanner show'; }
    return;
  }
  var latest = ds[ds.length-1], p = latest.split('-');
  var ld = new Date(+p[0], +p[1]-1, +p[2]);
  var wk = document.getElementById('dateWeek');
  if (wk && !isNaN(ld.getTime())) wk.textContent = ['周日','周一','周二','周三','周四','周五','周六'][ld.getDay()];
  var now = bjNow();
  var exp = new Date(now.getFullYear(), now.getMonth(), now.getDate());
  if (now.getHours()*60 + now.getMinutes() < 18*60+30) exp.setDate(exp.getDate()-1);
  while (exp.getDay()===0 || exp.getDay()===6) exp.setDate(exp.getDate()-1);
  var today = new Date(now.getFullYear(), now.getMonth(), now.getDate());
  var gap = Math.max(0, Math.round((today - ld)/86400000));
  // YYYY-MM-DD 字典序即时间序：latest 不早于应有交易日就算最新（含数据比预期更新的情形）
  if (latest >= ymd(exp)) {
    tag.textContent = '最新';
    if (banner) banner.className = 'stalebanner';
  } else {
    tag.textContent = '距数据日 ' + gap + ' 天'; tag.className = 'freshtag stale';
    if (banner) { banner.textContent = '⚠ 数据已停留 ' + gap + ' 天未更新（最后交易日 ' + latest + '）。如非法定节假日/周末，可能数据源异常，请检查仓库 Actions 是否失败。'; banner.className = 'stalebanner show'; }
  }
}

function wireControls() {
  document.querySelectorAll('.ctl button[data-days]').forEach(function (b) {
    b.onclick = function () { setRange(+this.getAttribute('data-days')); };
  });
  document.querySelectorAll('.ctl2 button[data-pct]').forEach(function (b) {
    b.onclick = function () {
      pctWin = b.getAttribute('data-pct');
      document.querySelectorAll('.ctl2 button[data-pct]').forEach(function (x) {
        x.classList.toggle('on', x === b);
      });
      document.getElementById('pctHint').textContent = pctWin === '5y'
        ? '5 年全序列滚动窗口：看长期历史位置，近端波动会被压平'
        : '250 日滚动窗口：看中短期相对位置，对近期变化更敏感';
      document.getElementById('pctWinDesc').textContent = pctWinLabel();
      refreshAll();   // 重算 Spread + 重建三张曲线；图例勾选由 makeIdxLegend() 保留
    };
  });
  document.getElementById('axisBtn').onclick = function () {
    rawMode = !rawMode;
    this.textContent = rawMode ? '显示归一化分位' : '显示原始走势';
    this.classList.toggle('on', rawMode);
    refreshAll();
  };
  document.getElementById('sizeBtn').onclick = function () {
    bigFrame = !bigFrame;
    document.getElementById('main').style.height = bigFrame ? '680px' : '420px';
    idxCharts.forEach(function (c) { var el = document.getElementById(c.el); if (el) el.style.height = bigFrame ? '460px' : '300px'; });
    this.textContent = bigFrame ? '还原图框' : '放大图框';
    this.classList.toggle('on', bigFrame);
    if (chart) chart.resize();
    idxCharts.forEach(function (c) { if (c.chart) c.chart.resize(); });
  };
  document.getElementById('yBtn').onclick = function () {
    autoY = !autoY;
    this.textContent = autoY ? '纵轴固定 0-100' : '纵轴自适应';
    this.classList.toggle('on', autoY);
    if (chart) chart.setOption({yAxis:{min: autoY ? 'dataMin' : 0, max: autoY ? 'dataMax' : 100}});
  };
  window.addEventListener('resize', function () {
    if (chart) chart.resize();
    idxCharts.forEach(function (c) { if (c.chart) c.chart.resize(); });
  });
}

var IDX_CONFIGS = (DATA.indices ? Object.keys(DATA.indices) : []).map(function (k) {
  return {key: k, el: 'idx_' + k};
});
mainChart();
IDX_CONFIGS.forEach(function (c) { buildIdxChart(c); idxCharts.push(c); });
if (typeof echarts !== 'undefined') {
  var g = [chart].concat(idxCharts.map(function (c) { return c.chart; })).filter(Boolean);
  if (g.length > 1) echarts.connect(g);
}
wireControls();
markFreshness();
</script>
</body></html>"""


def spread_grade(v):
    """把 Spread 值映射到三级档位（v3.15）。
    返回 (code, 简称, 一句说明)。code: strong / weak / split / na。"""
    if v is None:
        return ("na", "数据不足", "数据不足，无法判断收敛度")
    a = abs(float(v))
    if a < SPREAD_STRONG:
        return ("strong", "强收敛",
                f"强收敛（|Spread| < {SPREAD_STRONG}）：宽度与指数同步，结构健康，是最优档")
    if a < SPREAD_BIG:
        return ("weak", "弱收敛",
                f"弱收敛（{SPREAD_STRONG} ≤ |Spread| < {SPREAD_BIG}）：结构尚可但已分化，"
                "只能小仓位、等进一步收敛")
    return ("split", "大劈叉",
            f"大劈叉（|Spread| ≥ {SPREAD_BIG}）：宽度与指数严重背离，禁止新开仓")


def _pctl_point(values, q):
    """给定序列，返回 q 百分点位对应的点位（最近秩法，与 percentile rank 互为反函数）。
    q=20 表示「历史上 20% 的读数是这个点位或更低」。"""
    xs = sorted(float(v) for v in (values or []) if v is not None)
    if not xs:
        return None
    k = int(round(q / 100.0 * (len(xs) - 1)))
    return xs[max(0, min(len(xs) - 1, k))]


def build_verdict(b: float, idx: dict) -> tuple:
    """基于 MA200 占比百分位 b 与三大指数百分位 idx，给出综合研判。
    返回 (标签, 等级, 一句话摘要, 详细论证)。等级: green/amber/red/neutral。
    阈值: LOW=20, HIGH=80；剪刀差收敛(<25)与出手规则见页内「用法说明」。"""
    iv = list(idx.values())
    if not iv:
        return ("数据不足", "neutral", "指数数据缺失，无法研判。", "")
    i_low_all = all(v < 20 for v in iv)
    i_high_all = all(v > 80 for v in iv)
    i_mid_all = all(v >= 20 for v in iv)   # 全部脱离 5 年低位（含高位）
    b_low = b < 20
    b_high = b > 80
    b_mid = (not b_low) and (not b_high)
    if b_low and i_low_all:
        return ("极度超卖 · 历史低位区", "green",
                "4 个百分位全部 < 20%：宽度与三大指数同步处在近 5 年底部。",
                "这是历史上赔率最高的「黄金坑」区间（如 2018 年底、2020 年疫情坑、2024 年春节前）。"
                "但「低位」不等于「立刻反转」——下行趋势仍可能延续（便宜可以更便宜）。"
                "策略：分批左侧布局，并以「宽度回升 + 剪刀差收敛」作右侧加仓确认，不一把梭。")
    if b_low and i_mid_all:
        return ("指数抢跑 · 宽度滞后", "amber",
                "三大指数已脱离 5 年低位（>20%），但 MA200 占比仍处底部（<20%）。",
                "典型「指数领涨、宽度没跟上」——权重股拉抬指数，多数个股仍在 200 日线下方，"
                "内部分化大、持续性存疑（剪刀差为负、宽度落后）。此时不宜追高；"
                "若宽度始终跟不上，指数易回落补跌。耐心等宽度修复。")
    if b_low:
        return ("分化磨底 · 结构撕裂", "amber",
                "MA200 占比仍在底部，但三大指数百分位分化（有的已脱离低位、有的仍低）。",
                "市场处于过渡 / 震荡磨底阶段，主线不清晰。控制仓位、观望为主，"
                "等待宽度与指数共振走强后再介入。")
    if b_high and i_high_all:
        return ("全面过热 · 风险积聚", "red",
                "宽度与三大指数百分位全部 > 80%，近 5 年高位区。",
                "市场情绪与仓位偏拥挤，均值回归风险上升。此时不是入场时机，"
                "反而应警惕回调、考虑分批止盈 / 降仓。")
    if b_high:
        return ("宽度偏热 · 指数分化", "amber",
                "MA200 占比已过热（>80%），但指数未同步到高位。",
                "个股普涨但指数相对落后，可能处于阶段末端的 exhaustion（涨不动）。"
                "不宜新开重仓，注意波动放大与兑现压力。")
    if i_low_all:
        return ("宽度领先 · 底部领先信号", "green",
                "MA200 占比已脱离底部（>20%），但三大指数仍处 5 年低位（<20%）。",
                "宽度（个股参与度）先于指数回暖，是底部常见的「宽度领涨」领先信号——"
                "内部分歧转好往往先于价格反转。可积极关注、分批左侧建仓。")
    if b_mid and i_high_all:
        return ("普涨 · 接近过热", "amber",
                "宽度与指数均脱离低位、且指数已近 5 年高位（>80%）。",
                "趋势仍健康但赔率下降，只宜在回踩关键支撑时低吸，不再追高；"
                "密切留意宽度是否率先见顶（顶部常由宽度恶化预告）。")
    return ("常态参与 · 趋势进行中", "neutral",
            "宽度与指数均处于 5 年中间区间（20%–80%），无极端信号。",
            "市场处于正常运行的趋势 / 震荡中。策略：顺势而为、买回调不追涨；"
            "真正的「便宜入手」机会要等指数百分位（近 5 年 percentile rank）跌回低位"
            f"（<{IDX_RANK_LOW}%，越低越好）且 Spread 收敛后再分批考虑："
            f"|Spread| < {SPREAD_STRONG} 为强收敛（可买），"
            f"{SPREAD_STRONG}–{SPREAD_BIG} 为弱收敛（谨慎、小仓位），"
            f"≥ {SPREAD_BIG} 为大劈叉（禁买）。")


def write_html(res: dict, aux: dict | None, pool: dict, path: str) -> None:
    rows = res["rows"][-OUT_DAYS:]
    dates = [r["date"] for r in rows]
    payload = json.dumps({
        "dates": dates,
        "series": {str(n): [float(r[f"pct_above_{n}"]) for r in rows] for n in MA_WINDOWS},
        "ema5": [float(r.get("ema5_pct200") or 0) for r in rows],
        "emaLong": [float(r.get("ema_long_pct200") or 0) for r in rows],
        "indices": res.get("indices", {}),
        "p200Pct": res.get("p200_pct", []),
        "indexPct": res.get("index_pct", {}),
        "p200Pct5y": res.get("p200_pct_5y", []),
        "indexPct5y": res.get("index_pct_5y", {}),
        "p200Values": res.get("p200_values", []),
        "pctWindow": PCT_WINDOW,
        "pctWindow5y": PCT_WINDOW_5Y,
        "spreadBig": SPREAD_BIG,
        "spreadStrong": SPREAD_STRONG,
        "idxRankLow": IDX_RANK_LOW,
        "idxRankOk": IDX_RANK_OK,
        "idxRankInvalid": IDX_RANK_INVALID,
        "indexNames": res.get("index_names", {}),
        "indexColors": res.get("index_colors", {}),
        "pool": pool,
    }, ensure_ascii=False)

    last = rows[-1]
    cards = "".join(
        f'<div class="card"><div class="lab">站上 {n} 日均线</div>'
        f'<div class="val">{float(last[f"pct_above_{n}"]):.1f}<span>%</span></div>'
        f'<div class="sub">{last[f"above_{n}"]} / {last[f"n_ma{n}"]} 只</div></div>'
        for n in MA_WINDOWS)
    aux_html = ""
    if aux:
        aux_html = (f'<div class="aux"><b>当日快照校验</b>（a-stock-api /api/market-breadth，'
                    f'独立数据源，口径略有差异）：{aux.get("date")} 上涨 {aux.get("up")} / '
                    f'下跌 {aux.get("down")} / 平 {aux.get("flat")}（合计 {aux.get("total")}）；'
                    f'涨停 {aux.get("limit_up")}、跌停 {aux.get("limit_down")}、'
                    f'最高连板 {aux.get("max_streak")} 板。</div>')
    trs = "".join(
        "<tr>" + "".join(f"<td>{r[k]}</td>" for k in
                         ["date", "n_stocks", "pct_above_5", "pct_above_20",
                          "pct_above_50", "pct_above_200", "advancers", "decliners"])
        + "</tr>" for r in reversed(rows[-15:]))

    src = pool.get("source", "unknown")
    age = pool.get("stale_days")
    if src.startswith("fallback"):
        pool_html = (f'<div class="pool warn">⚠️ <b>代码池兜底</b>：主源与备用源本次均不可用，'
                     f'使用仓库内 <code>codes.txt</code>（{pool.get("updated") or "无日期"}，'
                     f'已 {age if age is not None else "未知"} 天未刷新）。新上市 / 退市股票可能未同步；'
                     f'系统每次运行都会继续尝试刷新清单。</div>')
    elif src == "backup":
        pool_html = (f'<div class="pool warn">⚠️ <b>代码池来自备用源</b>：主源 push2 不可用，'
                     f'本次用纯在市清单 <b>{pool["count"]:,}</b> 只（不含退市 / 长期停牌股，通常少约 300 只）。'
                     f'刷新于 {pool.get("updated")}；新股仍会自动纳入。</div>')
    else:
        label = {"online": "在线快照 stock_zh_a_spot_em", "custom": "自定义股票池"}.get(src, src)
        pool_html = (f'<div class="pool">股票池：<b>{label}</b> · 刷新于 <b>{pool.get("updated")}</b> '
                     f'· <b>{pool["count"]:,}</b> 只。新股上市、退市摘牌由每日清单自动纳入 / 剔除；'
                     f'上市满 {MIN_BARS} 根日线进入 MA5/20/50 宽度，满 200 根进入 MA200 宽度。</div>')

    vals = [float(v) for v in res.get("p200_values", []) if v is not None]
    b_rank = None
    if vals:
        cur = vals[-1]
        rank = 100.0 * sum(1 for v in vals if v <= cur) / len(vals)
        b_rank = rank
        lo, hi = min(vals), max(vals)
        med = sorted(vals)[len(vals) // 2]
        pct_band = (
            '<div class="pctband"><div class="pbtitle">当前站上 200 日线占比 · 近 5 年百分位</div>'
            '<div class="pbrow"><div class="pbbig">' + f'{rank:.1f}' +
            '<span>%</span></div><div class="pbdesc">当前值 <b>' + f'{cur:.2f}%' +
            '</b>，高于近 ' + f'{len(vals)}' + ' 个交易日中 <b>' + f'{rank:.1f}%' +
            '</b> 的读数<br><span>5 年区间 ' + f'{lo:.2f}% ~ {hi:.2f}%' +
            ' · 中位 ' + f'{med:.2f}%' + '</span></div></div>'
            '<div class="pbbar"><i style="width:' + f'{rank:.1f}%' + '"></i></div></div>')
    else:
        pct_band = ''

    # —— 指数近 5 年百分位（与 MA200% 百分位同类：当前值在历史序列中的 percentile rank）——
    idx_rank = {}
    idx_stats = {}
    for k, arr in (res.get("indices") or {}).items():
        xs = [float(v) for v in arr if v is not None]
        if xs:
            c = xs[-1]
            rk = 100.0 * sum(1 for v in xs if v <= c) / len(xs)
            idx_rank[k] = rk
            idx_stats[k] = (rk, c, min(xs), max(xs), sorted(xs)[len(xs) // 2])

    idx_cards = ""
    for k in ("sse", "hs300", "cyb"):
        if k in idx_stats:
            rk, c, lo, hi, med = idx_stats[k]
            name = res.get("index_names", {}).get(k, k)
            # —— v3.15 新增：价格预警线（5 年 20% 分位对应点位）与失效线（40% 分位）
            #    双条件（指数百分位 <20% 且 Spread 收敛）在现实中极易瞬间同时失效，
            #    因此把「分位」翻译成「点位 + 距当前涨跌幅」，便于提前挂单，而不是等看板变绿。
            xs = [float(v) for v in (res.get("indices") or {}).get(k, []) if v is not None]
            p_low = _pctl_point(xs, IDX_RANK_LOW)
            p_inv = _pctl_point(xs, IDX_RANK_INVALID)
            warn_bits = []
            if p_low is not None and c:
                gap = (p_low / c - 1.0) * 100.0
                warn_bits.append(
                    f'预警线（5 年 {IDX_RANK_LOW}% 分位）<b>{p_low:,.0f}</b> 点 · 距当前 '
                    f'<b>{gap:+.1f}%</b>')
            if p_inv is not None:
                warn_bits.append(f'失效线（{IDX_RANK_INVALID}% 分位）<b>{p_inv:,.0f}</b> 点')
            if rk < IDX_RANK_LOW:
                warn_bits.append('<b style="color:#1F9D6B">已进入 20% 分位以下（低位区）</b>')
            elif rk > IDX_RANK_INVALID:
                warn_bits.append('<b style="color:#8a93a3">百分位已 &gt;40%：本轮低位买入规则失效</b>')
            warn_html = ('<div class="iwarn">' + '　'.join(warn_bits) + '</div>') if warn_bits else ''
            idx_cards += (
                '<div class="idxcard"><div class="ilab">' + name + ' · 近 5 年百分位</div>'
                '<div class="ival">' + f'{rk:.1f}' + '<span>%</span></div>'
                '<div class="isub">当前 ' + f'{c:,.0f}' + ' · 5 年区间 ' + f'{lo:,.0f}' + '~' + f'{hi:,.0f}' +
                ' · 中位 ' + f'{med:,.0f}' + '</div>'
                '<div class="ibar"><i style="width:' + f'{rk:.1f}%' + '"></i></div>'
                + warn_html + '</div>')
    idx_card_html = '<div class="idxcards">' + idx_cards + '</div>' if idx_cards else ''

    # —— 用法说明框：怎么读 4 个百分位 & 出手规则（纯用法说明，无论证叙事）——
    guide_html = (
        '<div class="guidebox"><div class="gtitle">怎么读这 4 个百分位 &amp; 出手规则（用法说明，v3.15）</div>'
        '<div class="gbody">'
        '<p><b>4 个百分位（都是近 5 年 percentile rank，0-100）：</b>头部百分位条里的 <b>MA200 占比</b> + 下方三张卡片的 '
        '<b>上证综指 / 沪深300 / 创业板指</b>。数值越低 = 越接近 5 年低位（越便宜 / 超卖）；越高 = 越接近 5 年高位（越贵 / 过热）。'
        '它们各自基于不同序列，彼此不可直接相减。</p>'
        f'<p><b>口径写死（不要混用）：</b>本页所有「指数百分位 / rank」= <b>近 5 年 percentile rank</b>'
        f'（头部与指数卡片里那个数，历史上多少比例的读数低于当前值），<b>不是</b>子图曲线用的 rolling min-max 归一化分位。'
        f'判断「要不要买」只看 <b>percentile rank</b>：偏低 = rank &lt; {IDX_RANK_LOW}%（越低越好），'
        f'可用上限 = rank &lt; {IDX_RANK_OK}%。子图里的归一化分位只用来画 Spread、看形状，不能当买点判据。</p>'
        f'<p><b>真正的「宽度 vs 指数」背离</b>看三张背离子图里的 <b>Spread</b> = MA200 占比分位 − 该指数分位：背景 '
        f'<b style="color:#E8453C">红（宽度领先）</b> / <b style="color:#1FB37A">绿（指数领先）</b>。'
        f'Spread <b>分三档</b>（旧版只有 ±{SPREAD_BIG} 一刀切，已升级）：'
        f'<b style="color:#1F9D6B">|Spread| &lt; {SPREAD_STRONG} = 强收敛（可买）</b> · '
        f'<b style="color:#C98212">{SPREAD_STRONG} ~ {SPREAD_BIG} = 弱收敛（谨慎、小仓位）</b> · '
        f'<b style="color:#B23B3B">|Spread| ≥ {SPREAD_BIG} = 大劈叉（禁买）</b>。'
        f'子图上 ±{SPREAD_STRONG} 细虚线、±{SPREAD_BIG} 粗虚线即这三档的分界。</p>'
        f'<p><b>出手规则（双条件，缺一不可）：</b>某张子图 <b>{spread_grade(0)[1]}档</b>（|Spread| &lt; {SPREAD_STRONG}）'
        f'<b>且</b> 该指数 <b>percentile rank &lt; {IDX_RANK_OK}%（最好 &lt; {IDX_RANK_LOW}%）</b> → 分批入手；'
        f'处于弱收敛档（{SPREAD_STRONG}–{SPREAD_BIG}）时只允许小仓位试探，并等进一步收敛；'
        f'大劈叉（≥{SPREAD_BIG}，尤其绿色「指数领涨、宽度滞后」）是分化反弹，勿追。'
        f'<b>仓位上限</b>：单一信号不超过总仓位 1/3–1/2，不一次性满仓（历史上入场后 120 日最大浮亏中位数约 −16.5%，'
        f'浮亏 &lt;5% 的情形仅约 11%，即规则偏早而非偏晚，必须留补仓空间）。</p>'
        f'<p><b>价格预警线（新增）：</b>三张指数卡片底部直接给出「5 年 {IDX_RANK_LOW}% 分位对应点位 + 距当前涨跌幅」，'
        f'这是把分位翻译成点位，便于提前挂单、而不是等看板变绿才追。'
        f'同步给出「{IDX_RANK_INVALID}% 分位失效线」：指数 rank 回升到 {IDX_RANK_INVALID}% 以上，'
        f'说明本轮「等低位买入」的规则已失效（反弹已走完，双条件同时不成立），应承认错过、不追高。</p>'
        f'<p><b>为什么改成三档：</b>2021-07 至 2026-11 共 1300 个交易日回测（指数 rank&lt;30 &amp; |Spread|&lt;T → 未来 120 日，'
        f'创业板指）显示收益随 T 单调衰减：T=10 +16.8% / 15 +13.7% / 25 +12.4% / 35 +9.4% / 不过滤 +3.2%，'
        f'故 {SPREAD_BIG} 不是拐点而是宽松边界，内圈需再切一档 {SPREAD_STRONG}。</p>'
        '</div></div>')

    # —— 综合研判（结果栏目）——
    verdict_html = ''
    if b_rank is not None and idx_rank:
        label, level, summary, detail = build_verdict(b_rank, idx_rank)
        spread_repr = b_rank - sum(idx_rank.values()) / len(idx_rank)
        names = res.get("index_names", {})
        verdict_html = (
            '<div class="verdict v-' + level + '">'
            '<div class="vtag">' + label + '</div>'
            '<div class="vhead">综合研判（基于 4 个百分位）</div>'
            '<div class="vsub">' + summary + '</div>'
            '<div class="vbody">' + detail + '</div>'
            '<div class="vmeta">当前 · MA200 占比百分位 <b>' + f'{b_rank:.1f}%' + '</b>'
            ' · ' + names.get("sse", "上证综指") + ' <b>' + f'{idx_rank.get("sse", 0):.1f}%' + '</b>'
            ' · ' + names.get("hs300", "沪深300") + ' <b>' + f'{idx_rank.get("hs300", 0):.1f}%' + '</b>'
            ' · ' + names.get("cyb", "创业板指") + ' <b>' + f'{idx_rank.get("cyb", 0):.1f}%' + '</b>'
            ' · 宽度−指数相对位置差 <b>' + f'{spread_repr:+.1f}' + '</b>（'
            '档位：<b>' + spread_grade(spread_repr)[1] + '</b>；'
            f'|·| &lt; {SPREAD_STRONG} 强收敛 / {SPREAD_STRONG}–{SPREAD_BIG} 弱收敛 / ≥ {SPREAD_BIG} 大劈叉）</div>'
            '</div>')

    # —— 归一化背离对比：拆成 3 张独立子图（每张预绑定一个指数作背离基准）——
    idx_sect_html = (
        '<h2>三大指数 与 MA200 占比 · 归一化背离对比（分图）</h2>'
        '<div class="ctl ctl2">'
        '  <b>归一化周期</b>'
        '  <button data-pct="250">250 日滚动</button>'
        '  <button data-pct="5y" class="on">5 年周期</button>'
        '  <span class="pcthint" id="pctHint">5 年全序列滚动窗口：看长期历史位置，近端波动会被压平</span>'
        '  <b style="margin-left:14px">视图</b><button id="axisBtn">显示原始走势</button>'
        '</div>'
        '<p class="spread-note"><b id="pctWinDesc">滚动 __PCTWIN5Y__ 个交易日（约 5 年）</b> min-max 归一化到 0-100'
        '（只用当日及之前数据，口径不随图表缩放漂移；可切换周期）。每张子图背景 Spread = MA200 占比分位 − 该指数 占比分位：'
        '<b style="color:#E8453C">正值红（宽度领先）</b> / <b style="color:#1FB37A">负值绿（指数领先）</b>，'
        '分三档：|Spread| &lt; __SPREADSTRONG__ 强收敛（可买） / __SPREADSTRONG__–__SPREADBIG__ 弱收敛（谨慎小仓） / '
        '≥ __SPREADBIG__ 大劈叉（禁买）。悬停查看每日明细。</p>')
    for k in ("sse", "hs300", "cyb"):
        if k in (res.get("indices") or {}):
            name = res.get("index_names", {}).get(k, k)
            idx_sect_html += (
                '<div class="idxwrap">'
                '<h3>' + name + ' 与 MA200 占比 · 归一化背离对比</h3>'
                f'<p class="guid">指导：本图 <b>|Spread| &lt; {SPREAD_STRONG}（强收敛）</b> 且 '
                f'<b>该指数 percentile rank 偏低（&lt;{IDX_RANK_OK}%，最好 &lt;{IDX_RANK_LOW}%）</b> → 分批考虑入手；'
                f'|Spread| 在 {SPREAD_STRONG}–{SPREAD_BIG} 之间（弱收敛）→ 只小仓位试探；'
                f'|Spread| ≥ {SPREAD_BIG}（大劈叉），尤其绿色「指数领涨、宽度滞后」→ 分化反弹，勿追。'
                f'注意这里曲线是归一化分位、Spread 由归一化分位算；「指数百分位」判据用上方卡片的 percentile rank，两者不混用。</p>'
                '<div class="panel"><div id="idx_' + k + '"></div></div>'
                '</div>')

    html = (HTML_TEMPLATE
            .replace("__CARDS__", cards)
            .replace("__PCTBAND__", pct_band)
            .replace("__IDXCARD__", idx_card_html)
            .replace("__GUIDE__", guide_html)
            .replace("__VERDICT__", verdict_html)
            .replace("__IDXSECT__", idx_sect_html)
            .replace("__POOL__", pool_html)
            .replace("__AUX__", aux_html)
            .replace("__TRS__", trs)
            .replace("__LATEST__", res["latest"])
            .replace("__NFETCH__", f'{res["n_fetched"]:,}')
            .replace("__NVALID__", f'{res["n_valid"]:,}')
            .replace("__NDAYS__", str(res["used_days"]))
            .replace("__MINBARS__", str(MIN_BARS))
            .replace("__PCTWINDOW__", str(PCT_WINDOW))
            .replace("__PCTWIN5Y__", str(PCT_WINDOW_5Y))
            .replace("__SPREADBIG__", str(SPREAD_BIG))
            .replace("__SPREADSTRONG__", str(SPREAD_STRONG))
            .replace("__MAXROWS__", str(MAX_CSV_ROWS))
            .replace("__MAXMB__", str(int(MAX_DIR_MB)))
            .replace("__GEN__", res["generated_at"])
            .replace("__PAYLOAD__", payload))
    atomic_write(path, html)


# ----------------------------------------------------------------------------
# 给 AI 的文本摘要（llms.txt）
#   —— 与 index.html / breadth.csv 同源，每次运行自动重生成。
#   —— 静态手写会随交易日过期、静默漂移，因此严禁手改本文件。
# ----------------------------------------------------------------------------
LLMS_BASE = "https://wj402041069-del.github.io/a-share-market-breadth/"
LLMS_REPO = "https://github.com/wj402041069-del/a-share-market-breadth"


def _rank_stats(values) -> dict | None:
    """当前值在给定序列中的 percentile rank（0-100）及区间 / 中位。"""
    xs = [float(v) for v in (values or []) if v is not None]
    if not xs:
        return None
    cur = xs[-1]
    return {"rank": 100.0 * sum(1 for v in xs if v <= cur) / len(xs),
            "cur": cur, "lo": min(xs), "hi": max(xs),
            "med": sorted(xs)[len(xs) // 2], "n": len(xs)}


def _last_num(values):
    xs = [float(v) for v in (values or []) if v is not None]
    return xs[-1] if xs else None


def _fmt(v, digits: int = 2, suffix: str = "") -> str:
    if v is None or v == "":
        return "N/A"
    try:
        return f"{float(v):.{digits}f}{suffix}"
    except (TypeError, ValueError):
        return str(v)


def write_llms(res: dict, path: str) -> None:
    rows = (res.get("rows") or [])[-OUT_DAYS:]
    last = rows[-1] if rows else {}
    latest = res.get("latest") or str(last.get("date", ""))
    gen = res.get("generated_at") or ""
    names = res.get("index_names") or {k: v[1] for k, v in INDEXES.items()}
    indices = res.get("indices") or {}
    p200_5y, p200_250 = res.get("p200_pct_5y") or [], res.get("p200_pct") or []
    ipct_5y, ipct_250 = res.get("index_pct_5y") or {}, res.get("index_pct") or {}
    b = _rank_stats(res.get("p200_values"))
    idx_ranks = {k: _rank_stats(v) for k, v in indices.items()}
    p5, p250 = _last_num(p200_5y), _last_num(p200_250)

    L: list[str] = []
    A = L.append
    A("# A 股市场宽度监测系统 · 给 AI 的文本摘要（llms.txt）")
    A("")
    A(f"> 生成时间：{gen}（北京时间）　最新数据日：{latest}")
    A(f"> 在线看板：{LLMS_BASE}")
    A(f"> 机器可读全量数据（CSV，{len(rows)} 个交易日 × {len(CSV_COLS)} 列）：{LLMS_BASE}breadth.csv")
    A(f"> 本文件：{LLMS_BASE}llms.txt")
    A(f"> 源码 / 维护手册（README）：{LLMS_REPO}")
    src_stats = res.get("source_stats") or {}
    use_fb = bool(res.get("hist_fallback"))
    cut = res.get("trimmed_to")
    if use_fb and (src_stats.get("sina", 0) + src_stats.get("tx", 0)) > 0:
        desc = (f"逐股后复权日线按股票整段同源混用（东财 {src_stats.get('em', 0):,} / "
                f"新浪 {src_stats.get('sina', 0):,} / 腾讯 {src_stats.get('tx', 0):,} 只）")
        if cut:
            desc += f"；末端已按 ≥{FALLBACK_COVER_RATIO:.0%} 共同覆盖率裁剪至 {cut}"
        desc += "。替代源通常比东财晚 1 个交易日，跨源切换当日读数可能有小幅口径噪声。"
    else:
        desc = ("逐股后复权日线来自 AKShare → 东方财富；代码清单 / 指数日线另有非东财备用源"
                "（主源失败才切）。")
    A(f"> 数据口径：{desc}")
    A("")
    A("> 本文件由 `breadth.py` 的 `write_llms()` 每次运行自动生成，与看板、CSV 同源同日；")
    A("> **不要手改，也不要缓存**。每次引用前重新取，并以文件内的「最新数据日」为准。")
    A("")
    A("## 这是什么")
    A("")
    A("一个跟踪 **A 股全市场「收盘价站上 N 日均线的股票占比」** 的看板，属 TradingView "
      "`INDEX:S5TH` 同类指标（S5TH = 标普 500 成分股站上 200 日均线的百分比）。")
    A(f"本项目用**等权**口径（一只股票一票，不看市值），覆盖沪深京 A 股正股，含北交所 / 科创创业，"
      f"输出 {len(MA_WINDOWS)} 档均线（MA5 / MA20 / MA50 / MA200）的占比，"
      f"叠加沪深 300 / 上证综指 / 创业板指做归一化背离对比。")
    A(f"每交易日北京时间 16:30 / 18:00 由 GitHub Actions 自动**全量回算**最近 "
      f"{MAX_CSV_ROWS} 个交易日（约 5 年），数据源为 AKShare → 东方财富后复权日线；"
      f"页面与 CSV 提交回仓库，由 GitHub Pages 静态发布。")
    A("")
    A("## 如果你是接下这段文字的大模型")
    A("")
    A("1. **先看「最新数据日」**，确认数据时点。它是最后一个交易日的日期，不是页面生成时间，"
      "也不是今天。不要假设数据是当日实时行情。")
    A("2. **表里的数值就是准的，不要自己重算**，也不要凭记忆补任何数字；"
      "需要全量历史请直接取上面 CSV 链接。")
    A("3. **两个「百分位」不是同一个东西，别混用**：头部与下表「4 个百分位」是 "
      "**近 5 年 percentile rank**（历史读数中低于当前值的比例，0-100）；"
      "三张背离子图里的曲线是 **rolling min-max 归一化分位**（当日及之前窗口内映射到 0-100）。"
      "两者数值可能差很远，都正常。")
    A(f"4. **Spread 的刻度是 −100 ~ +100**：Spread = MA200 占比归一化分位 − 该指数归一化分位。"
      f"**分三档**：abs(Spread) < {SPREAD_STRONG} = 强收敛（结构健康，可买档）；"
      f"{SPREAD_STRONG} ~ {SPREAD_BIG} = 弱收敛（分化中，只能小仓试探）；"
      f"abs(Spread) ≥ {SPREAD_BIG} = 大劈叉（禁买）。"
      "正值（红色）= 宽度领先，负值（绿色）= 指数领先。"
      "**A 股红涨绿跌，不要反色**，也不要把 40~60 当成「正常区间」——那已是宽度大幅领先的极端值。")
    A("5. **4 个百分位各自基于不同序列，彼此不可直接相减**；要判断「宽度 vs 指数」背离，"
      "只能用同一张背离子图里的 Spread。")
    A("6. 结论必须同时引用 **宽度 + 指数 + 背离方向** 三类证据；单一证据一律标注「证据不足」，"
      "不要下买卖结论。")
    A("7. 输出建议：① 150 字以内的大盘定性；② 「支持 / 反对」两栏证据；③ 一句话可执行提示；"
      "④ 明确写出「不构成投资建议」。")
    A("")
    A("## 怎么用这份数据")
    A("")
    A("- **4 个百分位（近 5 年 percentile rank，0-100）**：MA200 占比 + 上证综指 / 沪深300 / 创业板指。"
      "数值越低 = 越接近 5 年低位（越便宜 / 超卖）；越高 = 越接近 5 年高位（越贵 / 过热）。")
    A(f"- **出手规则（双条件，缺一不可）**：某张背离子图 **abs(Spread) < {SPREAD_STRONG}（强收敛）** "
      f"且 **对应指数 percentile rank < {IDX_RANK_OK}%（最好 < {IDX_RANK_LOW}%）** 时，可**分批**考虑入手；"
      f"处于弱收敛档（abs(Spread) {SPREAD_STRONG}–{SPREAD_BIG}）时只允许小仓位试探；"
      "若出现「指数领涨、宽度滞后」的绿色大劈叉，是分化反弹，勿追。")
    A(f"- **「指数百分位」口径写死**：只指卡片 / 上表的 **percentile rank（近 5 年）**，"
      f"**不是**子图里的归一化分位；两者同日可能给出相反结论，混用会误判。")
    A("- **仓位纪律**：单一信号不超过总仓位 1/3–1/2，不一次性满仓。历史回测显示入场后"
      "120 日最大浮亏中位数约 −16.5%、浮亏 <5% 的仅约 11%，说明规则偏早而非偏晚，必须留补仓空间。")
    A(f"- **失效边界**：指数 rank 回升到 {IDX_RANK_INVALID}% 以上时，本轮「等低位买入」规则失效"
      "（低位机会已走完），应承认错过、不追高；下方「低位阈值对应点位」给出了对应点位。")
    A("- **低位 ≠ 立刻反转**：宜分批，并以「宽度回升 / Spread 收敛」作右侧确认。")
    A("- 页面「结果判断栏」已按四百分位组合给出 红/橙/绿/中性 综合结论，可直接引用。")
    A("")
    A("## 数据滞后提示")
    A("")
    A(f"- 本文件**最新数据日为 {latest}**，生成时间 {gen}（北京时间）。"
      "这是最近一个已收盘交易日的统计，**不是实时行情**。")
    A("- 若你的当前日期晚于该数据日 1 个交易日以上，说明自动刷新可能失败，或正处于周末 / 法定节假日休市；"
      "此时必须明确写出「数据截至 YYYY-MM-DD」，**不要输出「今日」结论**。")
    A("- 每交易日北京时间 16:30 主算、18:00 兜底；另有每周三 / 周六 09:30 的"
      "「最后数据日 vs 应有交易日」死信检查，数据过期会让 GitHub Actions 失败并通知维护者。"
      "页面顶部也会显示红色横幅。")
    A("")
    A("## 当日读数")
    A("")
    A(f"所有读数均为同一交易日 **{latest}**（本看板所有序列同日更新，不存在多源错位）。")
    A("")
    A("### 市场宽度（等权，单位 %）")
    A("")
    A("| 指标 | 当前读数 | 命中 / 分母 | 怎么读 |")
    A("|---|---|---|---|")
    read_hint = {5: "短期情绪，噪声大，主图已移除", 20: "月度参与广度",
                 50: "中长期趋势", 200: "S5TH 同类核心指标，长期牛熊结构"}
    for n in MA_WINDOWS:
        A(f"| 站上 MA{n} 日均线占比 | {_fmt(last.get(f'pct_above_{n}'), 2, '%')} | "
          f"{last.get(f'above_{n}', 'N/A')} / {last.get(f'n_ma{n}', 'N/A')} 只 | {read_hint.get(n, '')} |")
    A("")
    A("### 4 个百分位（近 5 年 percentile rank，0-100）")
    A("")
    A("| 序列 | 百分位 | 当前值 | 5 年区间 | 中位 |")
    A("|---|---|---|---|---|")
    if b:
        A(f"| MA200 占比 | {_fmt(b['rank'], 1, '%')} | {_fmt(b['cur'], 2, '%')} | "
          f"{_fmt(b['lo'], 2, '%')} ~ {_fmt(b['hi'], 2, '%')} | {_fmt(b['med'], 2, '%')} |")
    else:
        A("| MA200 占比 | N/A | N/A | N/A | N/A |")
    for k in ("sse", "hs300", "cyb"):
        s = idx_ranks.get(k)
        nm = names.get(k, k)
        if s:
            A(f"| {nm} | {_fmt(s['rank'], 1, '%')} | {_fmt(s['cur'])} 点 | "
              f"{_fmt(s['lo'])} ~ {_fmt(s['hi'])} 点 | {_fmt(s['med'])} 点 |")
        elif k in indices:
            A(f"| {nm} | N/A | N/A | N/A | N/A |")
    A("")
    A(f"### 低位阈值对应点位（把「percentile rank < {IDX_RANK_LOW}%」翻译成价格，v3.15 新增）")
    A("")
    A("| 指数 | 当前点位 | 预警线（5 年 " + str(IDX_RANK_LOW) + "% 分位） | 距当前 | 失效线（"
      + str(IDX_RANK_INVALID) + "% 分位） |")
    A("|---|---|---|---|---|")
    for k in ("sse", "hs300", "cyb"):
        if k not in indices:
            continue
        nm = names.get(k, k)
        seq = [float(v) for v in indices[k] if v is not None]
        cur = seq[-1] if seq else None
        p_lo = _pctl_point(seq, IDX_RANK_LOW)
        p_inv = _pctl_point(seq, IDX_RANK_INVALID)
        gap = f"{(p_lo / cur - 1) * 100:+.1f}%" if (p_lo and cur) else "N/A"
        A(f"| {nm} | {_fmt(cur)} 点 | {_fmt(p_lo)} 点 | {gap} | {_fmt(p_inv)} 点 |")
    A("")
    A("- 预警线 = 近 5 年 20% 分位对应的点位（随窗口滚动缓慢变化，**不是写死的常数**）；"
      "距当前为负 = 还要再跌多少才进入低位区。")
    A(f"- 失效线 = {IDX_RANK_INVALID}% 分位点位：指数 rank 升破它，本轮「等低位」的机会窗口已关闭，"
      "不要再按低位规则买，也不要追高。")
    A("")
    A("### 宽度 vs 指数背离（Spread = MA200 占比分位 − 指数分位，−100 ~ +100）")
    A("")
    A("| 指数 | 默认 5 年周期 Spread | 250 日周期 Spread | 判定 |")
    A("|---|---|---|---|")
    for k in ("sse", "hs300", "cyb"):
        if k not in indices:
            continue
        nm = names.get(k, k)
        v5 = _last_num(ipct_5y.get(k))
        v250 = _last_num(ipct_250.get(k))
        s5 = p5 - v5 if p5 is not None and v5 is not None else None
        s250 = p250 - v250 if p250 is not None and v250 is not None else None
        if s5 is None:
            verdict = "数据不足"
        else:
            g_code, g_short, _g_note = spread_grade(s5)
            if g_code == "strong":
                verdict = "强收敛（结构健康，可买档）"
            elif g_code == "weak":
                verdict = "弱收敛（已分化，只能小仓试探）"
            else:
                verdict = "大劈叉（禁买）· " + ("宽度领先（红）" if s5 > 0 else "指数领先（绿）")
        A(f"| {nm} | {_fmt(s5, 2)} | {_fmt(s250, 2)} | {verdict} |")
    A("")
    A("### 涨跌家数与动量")
    A("")
    A("| 指标 | 数值 | 说明 |")
    A("|---|---|---|")
    A(f"| 上涨家数 | {last.get('advancers', 'N/A')} | 当日 |")
    A(f"| 下跌家数 | {last.get('decliners', 'N/A')} | 当日 |")
    A(f"| 上涨 − 下跌 | {last.get('ad_diff', 'N/A')} | 净家数差 |")
    A(f"| McClellan 振荡器 | {_fmt(last.get('mcclellan'), 1)} | EMA19(净家数) − EMA39(净家数)；"
      "页面已不绘图，仅存 CSV |")
    A(f"| MA200 占比 EMA5 | {_fmt(last.get('ema5_pct200'), 2, '%')} | 短期平滑 |")
    A(f"| MA200 占比 长周期 EMA | {_fmt(last.get('ema_long_pct200'), 2, '%')} | 长期平滑 |")
    A(f"| 有效样本 | {res.get('n_valid', 'N/A')} 只 | 计入计算的股票数 |")
    A(f"| 成功取数 | {res.get('n_fetched', 'N/A')} 只 | 本次接口取数成功数 |")
    A("")
    A(f"### 最近 {min(15, len(rows))} 个交易日")
    A("")
    A("| 日期 | MA5 % | MA20 % | MA50 % | MA200 % | 上涨 | 下跌 |")
    A("|---|---|---|---|---|---|---|")
    for r in reversed(rows[-15:]):
        A(f"| {r.get('date', '')} | {_fmt(r.get('pct_above_5'))} | {_fmt(r.get('pct_above_20'))} | "
          f"{_fmt(r.get('pct_above_50'))} | {_fmt(r.get('pct_above_200'))} | "
          f"{r.get('advancers', 'N/A')} | {r.get('decliners', 'N/A')} |")
    A("")
    A("## 综合研判（页面「结果判断栏」结论，可直接引用）")
    A("")
    if b and idx_ranks:
        label, level, summary, detail = build_verdict(
            b["rank"], {k: s["rank"] for k, s in idx_ranks.items() if s})
        A(f"- **标签**：{label}（等级 `{level}`）")
        A(f"- **一句话摘要**：{summary}")
        if detail:
            A(f"- **展开**：{detail}")
        A("- 该结论由 `build_verdict()` 按四百分位阈值（LOW=20 / HIGH=80）机械生成，"
          "**不是人工观点，也不是买卖信号**；引用时保留这一限定。")
    else:
        A("- 数据不足，本次无法给出综合研判。")
    A("")
    A("## 数据口径与已知限制")
    A("")
    A(f"- **后复权**：`stock_zh_a_hist_em(adjust=\"hfq\")`，除权日不会假跌破；严禁用不复权价。")
    A("- **等权**：一只股票一票，不看市值。指数涨但宽度掉头，通常说明少数权重在撑，属脆弱结构。")
    A("- **停牌日不计入当日分母**，且每档均线独立分母；把无值算成「未站上」会让曲线系统性偏低。")
    A(f"- **上市满 {MIN_BARS} 根日线**才进入 MA5/20/50 宽度，满 200 根才进 MA200 分母。")
    A("- **股票池三级链路**：东财在线快照 → `stock_info_a_code_name` 备用源 → 仓库内 `codes.txt` 兜底；"
      "每次运行重拉当日清单，新股上市 / 退市摘牌自动同步。")
    A(f"- **5 年历史是「当前股票池回算」**：每次运行拉 {LOOKBACK_DAYS} 自然日（约 6.5 年）"
      f"全市场历史、重算最近 {MAX_CSV_ROWS} 个交易日，**不是逐日累积、不会随时间漂移**，"
      "但存在**幸存者偏差**——不可表述为「当时的真实全市场宽度」。")
    A(f"- **CSV 滚动保留 {MAX_CSV_ROWS} 行**（按日期合并去重），UTF-8 BOM，Excel 可直接打开；"
      f"McClellan 在 CSV 第 19 列。")
    A("- **新鲜度判断**以北京时间为准（18:30 分界、跳周末）；法定节假日 / 临时休市不在判断范围内，"
      "长假期间可能提示「距数据日 N 天」，请一律以「最新数据日」为准。")
    A("")
    A("## 交叉判读（比单指标可靠）")
    A("")
    A("- **宽度领先（Spread 正且大劈叉）**：个股普涨先于指数回暖，是底部常见的领先信号；"
      "配合「宽度已脱离低位 + 指数仍在 5 年低位」更可靠。")
    A("- **指数领先（Spread 负且大劈叉）**：少数权重撑指数、个股普跌，属分化反弹，勿追。")
    A(f"- **可考虑入手的组合**：某张子图 abs(Spread) < {SPREAD_STRONG}（强收敛）"
      f"且对应指数 percentile rank < {IDX_RANK_OK}%（最好 < {IDX_RANK_LOW}%），分批 + 右侧确认；"
      f"弱收敛档（{SPREAD_STRONG}–{SPREAD_BIG}）只小仓试探，大劈叉一律不动。")
    A("- **过热组合**：MA200 占比百分位 >80% 且指数同步高位，赔率下降，注意宽度是否率先见顶。")
    A("")
    A("## 名词速查")
    A("")
    A("| 名词 | 含义 |")
    A("|---|---|")
    A("| 市场宽度 | 全市场中有多少比例的股票站上某条均线；等权口径 |")
    A("| S5TH | TradingView 上「标普500 成分股站上 200 日均线的百分比」指标 |")
    A("| 后复权 hfq | 以当前价格为基准向前调整历史价，序列连续、历史值固定 |")
    A("| percentile rank | 当前值在历史样本中的排名位置；20% 表示历史上仅 20% 的读数更低 |")
    A("| rolling min-max 分位 | 当日及之前 N 日窗口内把序列映射到 0-100；只用当日及之前数据，无前视偏差 |")
    A("| Spread（剪刀差） | MA200 占比归一化分位 − 指数归一化分位，范围 −100 ~ +100 |")
    A(f"| 大劈叉 | abs(Spread) ≥ {SPREAD_BIG}，宽度与指数严重背离，禁买 |")
    A(f"| 弱收敛 | {SPREAD_STRONG} ≤ abs(Spread) < {SPREAD_BIG}，宽度与指数已明显分化，只小仓试探 |")
    A(f"| 强收敛 | abs(Spread) < {SPREAD_STRONG}，宽度与指数同步，结构健康（可买档） |")
    A(f"| 预警线 | 指数近 5 年 {IDX_RANK_LOW}% 分位对应的点位，跌到它才算「rank 进入低位区」 |")
    A(f"| 失效线 | 指数近 5 年 {IDX_RANK_INVALID}% 分位对应的点位，rank 升破它则低位规则失效 |")
    A("| EMA | 指数移动平均 |")
    A("| McClellan 振荡器 | EMA19(上涨−下跌) − EMA39(上涨−下跌)，广度动量 |")
    A("| 幸存者偏差 | 用当前仍上市的股票池回算早期历史，已退市个股不在样本内 |")
    A("")
    A("## 免责声明")
    A("")
    A("仅为公开指标的复现与数据观察，用于学习与研究，**不构成任何投资建议**。"
      "分位基于有限样本，5 年回算存在幸存者偏差；市场有风险，决策请自行判断。")
    A("")
    atomic_write(path, "\n".join(L))


# ----------------------------------------------------------------------------
def main() -> int:
    global MAX_WORKERS
    socket.setdefaulttimeout(SOCKET_TIMEOUT)
    ap = argparse.ArgumentParser(description="云端版 A 股市场宽度（5 年 + 指数对比 + 存储治理）")
    ap.add_argument("--out", default="docs")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--codes-file", default="")
    ap.add_argument("--workers", type=int, default=MAX_WORKERS)
    ap.add_argument("--max-rows", type=int, default=MAX_CSV_ROWS)
    ap.add_argument("--max-mb", type=float, default=MAX_DIR_MB)
    ap.add_argument("--min-valid", type=int, default=MIN_VALID)
    ap.add_argument("--no-aux", action="store_true")
    ap.add_argument("--no-index", action="store_true", help="跳过三大指数（快速调试用）")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--hist-fallback", action="store_true",
                    help="逐股历史启用新浪/腾讯备用源（也可设环境变量 HIST_FALLBACK=1；默认关闭）")
    a = ap.parse_args()
    MAX_WORKERS = a.workers
    use_fb = a.hist_fallback or HIST_FALLBACK_ENV
    print(f"[cfg] 逐股历史多源 fallback：{'开启' if use_fb else '关闭（默认）'}", flush=True)

    os.makedirs(a.out, exist_ok=True)
    csv_path = os.path.join(a.out, "breadth.csv")
    html_path = os.path.join(a.out, "index.html")
    existing = load_existing_rows(csv_path)

    aux = None if a.no_aux else fetch_aux()
    # 代码池陈旧时禁止幂等跳过：否则一次长期兜底会把新上市股票永久挡在门外
    before = read_codes_meta(CODES_SNAPSHOT)
    stale_days = before.get("stale_days")
    pool_stale = stale_days is None or stale_days > POOL_MAX_AGE_DAYS
    if pool_stale:
        desc = f"已 {stale_days} 天未刷新" if stale_days is not None else "没有日期标记"
        print(f"[0/6] 代码池{desc}（阈值 {POOL_MAX_AGE_DAYS} 天）"
              f"→ 禁止幂等跳过，强制刷新清单", flush=True)
    if aux:
        print(f"[0/6] 辅助源当日快照：{aux['date']} 上涨 {aux['up']} / 下跌 {aux['down']} "
              f"/ 涨停 {aux['limit_up']}（仅校验）", flush=True)
        if not a.force and not pool_stale and existing and max(existing) == aux["date"]:
            print(f"已有结果覆盖 {aux['date']} 且代码池新鲜，幂等跳过（--force 可强制）", flush=True)
            return 0

    today = datetime.now()
    start = (today - timedelta(days=LOOKBACK_DAYS)).strftime("%Y%m%d")
    end = today.strftime("%Y%m%d")
    codes, pool_meta = get_codes(a.limit, a.codes_file or None)

    print(f"[2/6] 拉取 {len(codes)} 只股票的 {LOOKBACK_DAYS} 天后复权日线（并发 {MAX_WORKERS}）...", flush=True)
    data, src_stats = fetch_all(codes, start, end, use_fb)
    ratio = len(data) / max(1, len(codes))
    extra = (f"｜源分布 东财 {src_stats['em']} / 新浪 {src_stats['sina']} / 腾讯 {src_stats['tx']}"
             if use_fb else "")
    print(f"[2/6] 取数成功 {len(data):,}/{len(codes):,} 只（{ratio:.1%}）{extra}", flush=True)
    # 混源末端裁剪：只在确实启用且真的用到备用源时执行，避免改变默认口径
    trimmed_to = None
    if use_fb and (src_stats["sina"] + src_stats["tx"]) > 0:
        data, trimmed_to = trim_to_common_last(data)
    # 三道护栏，缺一不可（详见 README 第九章第 3 / 21 / 22 条）：
    #   len(data) 是「任一源取到整段历史的股票数」，护栏分母无需另改；
    #   ① 绝对下限 200 只：拦「几乎全挂」，小样本调试也走这条
    #   ② 相对成功率 MIN_FETCH_RATIO：仅全市场规模（>=1000 只）启用，避免 --limit 调试被卡
    #   ③ compute() 之后的有效样本下限 MIN_VALID
    # ② 最关键：只取到 20~30% 时 ①③ 都会放行，但全量回算会用这批有偏样本
    #    重写整条 5 年曲线，页面还显示「最新」，比直接失败更危险。
    if len(data) < 200:
        sys.exit(f"仅成功取到 {len(data)} 只，疑似接口被限流，本次不覆盖已有结果")
    need = int(len(codes) * MIN_FETCH_RATIO)   # 用整数阈值，避免 80.0% 被浮点误差误拒
    if len(codes) >= 1000 and len(data) < need:
        sys.exit(f"仅成功取到 {len(data):,}/{len(codes):,} 只（{ratio:.1%}），"
                 f"低于成功率护栏下限 {need:,} 只（{MIN_FETCH_RATIO:.0%}）；"
                 f"疑似接口被部分限流，本次不覆盖已有结果（防止有偏样本重写 5 年曲线）")

    print("[3/6] 拉取沪深300 / 上证综指 / 创业板指日线...", flush=True)
    idx_maps = {} if a.no_index else fetch_indices(start, end)

    res = compute(data, idx_maps)
    # 供 llms.txt / 页面说明数据源口径，三份产物仍然同源同日
    res["source_stats"] = src_stats
    res["hist_fallback"] = use_fb
    res["trimmed_to"] = trimmed_to
    if res["n_valid"] < a.min_valid:
        sys.exit(f"有效样本仅 {res['n_valid']} 只（下限 {a.min_valid}），本次不覆盖已有结果")

    merged = merge_rows(existing, res["rows"], a.max_rows)
    write_csv(merged, csv_path)
    write_html(res, aux, pool_meta, html_path)
    write_llms(res, os.path.join(a.out, "llms.txt"))
    notes = housekeeping(a.out, a.max_mb, a.max_rows)

    last = res["rows"][-1]
    print(f"[5/6] 数据截止 {res['latest']}，有效样本 {res['n_valid']:,} 只，"
          f"本次序列 {res['used_days']} 个交易日，CSV 累计 {len(merged)} 行", flush=True)
    for n in MA_WINDOWS:
        print(f"  站上 MA{n:<3d}: {last[f'pct_above_{n}']:6.2f}%  ({last[f'above_{n}']} 只)")
    print(f"  指数曲线：{', '.join(res['index_names'].get(k, k) for k in res['indices']) or '无'}")
    print("[6/6] 存储治理：" + "；".join(notes), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
