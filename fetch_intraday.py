#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""盘后拉取东财「涨停/炸板/跌停股池」+「候选池 1 分钟线」，写入 CNE 数据湖
（limit_events、minute_bars 两张表），并回填当日选股结果 screener_results 的涨跌情况，
带限速、重试与本地缓存。

数据源（东方财富公开接口，非官方，可能限频/改字段）：
  - 涨停股池  https://push2ex.eastmoney.com/getTopicZTPool
  - 炸板股池  https://push2ex.eastmoney.com/getTopicZBPool
  - 跌停股池  https://push2ex.eastmoney.com/getTopicDTPool
  - 1 分钟 K  https://push2his.eastmoney.com/api/qt/stock/kline/get?klt=1
                （免费接口只返回最新交易日约 240 根，正好用于每日盘后增量入库）
    1m 成交量单位「手」→ 换算为「股」（×100）与 daily_bars 口径一致；金额单位「元」。

候选池（拉 1 分钟线的股票）= 当日三池股票 ∪ 上一交易日连板最高梯队（来自 limit_events）。

缓存（默认 F:\\work\\multica\\scripts\\_cache_intraday）：
  pools_<YYYYMMDD>.json    三池原始返回
  minute_<YYYYMMDD>.csv    当日已抓取的 1 分钟线（按 symbol 增量补齐，中断可续跑）
  --force 强制重新抓取。

写库为幂等操作：按 trade_date 覆盖本地 parquet 快照（intraday_lake/<table>/trade_date=YYYY-MM-DD.parquet），
并把数据湖 cnequity.duckdb 中的占位空视图 limit_events / minute_bars 替换为读取这些 parquet 的视图
（LAKE_TABLES 还包含 screener_results / market_sentiment_daily，由其它脚本写入快照）。
选股表现回填：读 screener_results（trade_date=当日，由 stock_screener 写入）→ 用 daily_bars 算昨日收盘到
今日的 open_pct / chg_pct、用 limit_events 定涨停/炸板/跌停状态 → 写回当日快照。

用法：
  python fetch_intraday.py                    # 默认今天；若今天非交易日自动退回最近交易日
  python fetch_intraday.py --date 20261218
  python fetch_intraday.py --skip-minutes     # 只抓三池
  python fetch_intraday.py --force            # 忽略缓存重新抓取
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import random
import re
import sys
import time

import duckdb
import pandas as pd
import requests

DB_DEFAULT = r"F:\work\ai-berkshire\data\cnequity\duckdb\cnequity.duckdb"
CACHE_DEFAULT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_cache_intraday")
STORE_DEFAULT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "intraday_lake")

POOL_URLS = {
    "zt": "https://push2ex.eastmoney.com/getTopicZTPool",
    "zb": "https://push2ex.eastmoney.com/getTopicZBPool",
    "dt": "https://push2ex.eastmoney.com/getTopicDTPool",
}
POOL_SORTS = {"zt": "fbt:asc", "zb": "fbt:asc", "dt": "fund:asc"}
POOL_SOURCE = {"zt": "eastmoney_ztpool", "zb": "eastmoney_zbpool", "dt": "eastmoney_dtpool"}
POOL_LIMIT_TYPE = {"zt": "涨停", "zb": "炸板", "dt": "跌停"}
KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
MINUTE_SOURCE = "eastmoney_kline_klt1"
SINA_URL = "https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
MINUTE_SOURCE_SINA = "sina_kline_1m"

LIMIT_EVENT_COLS = [
    "symbol", "trade_date", "limit_type", "close", "pct_change", "amount",
    "amount_at_limit", "seal_amount", "float_market_cap", "total_market_cap",
    "turnover_rate", "first_limit_time", "last_limit_time", "open_count",
    "consecutive_limits", "recent_limit_ups", "recent_window_days",
    "source", "data_version", "fetched_at",
]
MINUTE_COLS = [
    "symbol", "trade_date", "bar_time", "frequency", "open", "high", "low",
    "close", "volume", "amount", "source", "data_version", "fetched_at",
]
# 数据湖里由 intraday_lake/*.parquet 支撑的四张表
LAKE_TABLES = ("limit_events", "minute_bars", "screener_results", "market_sentiment_daily")
# screener_results 的当日表现列（由 update_screener_performance 回填）
SCREENER_PERF_COLS = [
    "perf_open", "perf_high", "perf_low", "perf_close", "perf_pc",
    "open_pct", "chg_pct", "status", "perf_updated_at",
]


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------
def log(msg: str) -> None:
    print(f"[{dt.datetime.now():%Y-%m-%d %H:%M:%S}] {msg}", flush=True)


def polite_sleep(delay: float) -> None:
    if delay > 0:
        time.sleep(delay + random.uniform(0, min(0.15, delay * 0.3)))


def http_get_json(sess: requests.Session, url: str, params: dict,
                  retries: int = 3, backoff: float = 1.0, timeout: float = 15.0):
    """GET + JSON 解析，失败按指数退避重试。"""
    last = None
    for attempt in range(1, retries + 1):
        try:
            r = sess.get(url, params=params, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as exc:  # noqa: BLE001
            last = exc
            if attempt < retries:
                wait = backoff * (2 ** (attempt - 1))
                log(f"  请求失败({attempt}/{retries})：{exc!r}，{wait:.1f}s 后重试")
                time.sleep(wait)
    raise RuntimeError(f"请求失败（重试 {retries} 次）：{url}：{last!r}")


def parse_ymd(s: str) -> str:
    """接受 20261218 / 2026-12-18，返回 2026-12-18 格式。"""
    s = str(s).strip()
    if re.fullmatch(r"\d{8}", s):
        return f"{s[:4]}-{s[4:6]}-{s[6:]}"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return s
    raise SystemExit(f"日期格式错误：{s}（请用 YYYYMMDD 或 YYYY-MM-DD）")


def limit_ratio(symbol: str, name: str) -> float:
    """按板块/是否 ST 返回涨跌停幅度（口径同 market_sentiment.limit_ratio）。"""
    if symbol.startswith(("300", "301", "688", "689")):
        return 0.20
    if symbol.startswith(("8", "920", "4")):
        return 0.30
    return 0.05 if "ST" in str(name).upper() else 0.10


def resolve_trade_date(con, date_arg: str | None) -> str:
    """确定目标交易日：默认今天，若今天非交易日则退回最近一个交易日。"""
    if date_arg:
        return parse_ymd(date_arg)
    today = dt.date.today()
    iso = today.isoformat()
    try:
        row = con.execute(
            "select is_trading from trading_calendar where trade_date = CAST(? AS DATE)", [iso]
        ).fetchone()
        if row is not None and not bool(row[0]):
            row2 = con.execute(
                "select max(trade_date) from trading_calendar "
                "where is_trading and trade_date <= CAST(? AS DATE)", [iso]
            ).fetchone()
            if row2 and row2[0]:
                return str(row2[0])
    except Exception:  # noqa: BLE001
        pass
    return iso


def to_symbol(code: str) -> str:
    c = str(code).strip().zfill(6)
    if c.startswith(("8", "4", "92")):
        return f"{c}.BJ"
    if c.startswith("6"):
        return f"{c}.SH"
    return f"{c}.SZ"


def to_secid(symbol: str) -> str:
    code, ex = symbol.split(".")
    return ("1." if ex == "SH" else "0.") + code


def fmt_hms(v) -> str | None:
    """fbt/lbt 形如 92500（09:25:00）→ '09:25:00'。"""
    if v is None:
        return None
    try:
        iv = int(float(v))
    except (TypeError, ValueError):
        return None
    if iv <= 0:
        return None
    s = str(iv).zfill(6)
    return f"{s[0:2]}:{s[2:4]}:{s[4:6]}"


def _num(v, div: float = 1.0):
    if v is None:
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x / div if div != 1.0 else x


def _int(v):
    if v is None:
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# 三个池
# ---------------------------------------------------------------------------
def fetch_pools(sess, iso: str, args, cache_dir: str) -> dict:
    ymd = iso.replace("-", "")
    cache_path = os.path.join(cache_dir, f"pools_{ymd}.json")
    if os.path.exists(cache_path) and not args.force:
        with open(cache_path, encoding="utf-8") as f:
            pools = json.load(f)
        log(f"三池使用缓存：{cache_path}（zt={len(pools.get('zt', []))} zb={len(pools.get('zb', []))} dt={len(pools.get('dt', []))}）")
        return pools

    pools: dict = {}
    qdate = None
    for key, url in POOL_URLS.items():
        params = {
            "ut": "7eea3edcaed734bea9cbfc24409ed989", "dpt": "wz.ztzt",
            "Pageindex": "0", "pagesize": "10000",
            "sort": POOL_SORTS[key], "date": ymd,
        }
        j = http_get_json(sess, url, params, args.retries, args.backoff, args.timeout)
        data = j.get("data") or {}
        pool = data.get("pool") or []
        if data.get("qdate") and qdate is None:
            qdate = str(data.get("qdate"))
        pools[key] = pool
        log(f"拉取 {key} 池：{len(pool)} 条（rc={j.get('rc')}）")
        polite_sleep(args.delay)
    if qdate and len(qdate) == 8:
        pools["_qdate"] = qdate   # 接口返回数据的真实交易日（非交易日请求会返回上一交易日数据）

    os.makedirs(cache_dir, exist_ok=True)
    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(pools, f, ensure_ascii=False)
    log(f"三池已缓存：{cache_path}")
    return pools


def build_limit_events(pools: dict, iso: str, fetched_at: pd.Timestamp) -> pd.DataFrame:
    trade_date = dt.date.fromisoformat(iso)
    rows: list[dict] = []
    for key in ("zt", "zb", "dt"):
        for it in pools.get(key, []) or []:
            zttj = it.get("zttj") or {}
            base = dict(
                symbol=to_symbol(it.get("c")),
                trade_date=trade_date,
                limit_type=POOL_LIMIT_TYPE[key],
                close=_num(it.get("p"), 1000.0),          # 原始价 * 1000
                pct_change=_num(it.get("zdp")),
                amount=_num(it.get("amount")),
                float_market_cap=_num(it.get("ltsz")),
                total_market_cap=_num(it.get("tshare")),
                turnover_rate=_num(it.get("hs")),
                source=POOL_SOURCE[key],
                data_version="v1",
                fetched_at=fetched_at,
            )
            if key == "zt":
                base.update(
                    amount_at_limit=None,
                    seal_amount=_num(it.get("fund")),      # 封板资金
                    first_limit_time=fmt_hms(it.get("fbt")),
                    last_limit_time=fmt_hms(it.get("lbt")),
                    open_count=_int(it.get("zbc")),
                    consecutive_limits=_int(it.get("lbc")),
                    recent_limit_ups=_int(zttj.get("ct")),
                    recent_window_days=_int(zttj.get("days")),
                )
            elif key == "zb":
                base.update(
                    amount_at_limit=None,
                    seal_amount=None,
                    first_limit_time=fmt_hms(it.get("fbt")),
                    last_limit_time=None,
                    open_count=_int(it.get("zbc")),
                    consecutive_limits=None,
                    recent_limit_ups=_int(zttj.get("ct")),
                    recent_window_days=_int(zttj.get("days")),
                )
            else:  # dt
                base.update(
                    amount_at_limit=_num(it.get("fba")),   # 板上成交额
                    seal_amount=_num(it.get("fund")),      # 封单资金
                    first_limit_time=None,
                    last_limit_time=fmt_hms(it.get("lbt")),
                    open_count=_int(it.get("oc")),
                    consecutive_limits=_int(it.get("days")),  # 连续跌停天数
                    recent_limit_ups=None,
                    recent_window_days=None,
                )
            rows.append(base)
    df = pd.DataFrame(rows, columns=LIMIT_EVENT_COLS)
    for col in ("open_count", "consecutive_limits", "recent_limit_ups", "recent_window_days"):
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    return df


def save_table_snapshot(df: pd.DataFrame, store_dir: str, table: str, iso: str) -> str | None:
    """按 trade_date 落一份 parquet 到本地 intraday_lake 目录（幂等覆盖当日文件）。"""
    if len(df) == 0:
        return None
    d = os.path.join(store_dir, table)
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, f"trade_date={iso}.parquet")
    df.to_parquet(path, index=False)
    return path


def ensure_lake_views(con, store_dir: str, tables: tuple[str, ...] = LAKE_TABLES) -> None:
    """把数据湖 cnequity.duckdb 里的占位空视图 limit_events / minute_bars
    替换为读取本地 parquet（intraday_lake/<table>/*.parquet）的视图；
    screener_results 无占位视图，首次写入快照后直接新建视图。
    只替换「WHERE false」占位视图或本脚本创建的视图；遇到其他定义不覆盖。"""
    norm_store = store_dir.replace("\\", "/")
    for name in tables:
        tdir = os.path.join(store_dir, name)
        if not os.path.isdir(tdir) or not any(f.endswith(".parquet") for f in os.listdir(tdir)):
            log(f"跳过视图注册 {name}：{tdir} 暂无 parquet")
            continue
        kind = con.execute(
            "select table_type from information_schema.tables where table_name = ?", [name]
        ).fetchone()
        if kind and kind[0] == "BASE TABLE":
            log(f"{name} 已是实体表，跳过视图注册")
            continue
        if kind and kind[0] == "VIEW":
            row = con.execute("select sql from duckdb_views() where view_name = ?", [name]).fetchone()
            vsql = (row[0] if row else "") or ""
            if "where false" not in vsql.lower() and norm_store not in vsql.replace("\\", "/"):
                raise RuntimeError(f"{name} 已是其他视图，不覆盖：{vsql[:160]}")
        glob = f"{norm_store}/{name}/*.parquet"
        con.execute(
            f"CREATE OR REPLACE VIEW {name} AS "
            f"SELECT * FROM read_parquet('{glob}', union_by_name = true)"
        )
        log(f"已注册视图 {name} → {glob}")


def write_limit_events(con, df: pd.DataFrame, iso: str, store_dir: str, fetched_at) -> int:
    """保存当日 limit_events 快照并注册视图（parquet 幂等覆盖当日文件）。"""
    if len(df) == 0:
        return 0
    out = df.copy()
    out["trade_date"] = pd.to_datetime(out["trade_date"]).dt.date
    out["fetched_at"] = fetched_at
    path = save_table_snapshot(out, store_dir, "limit_events", iso)
    log(f"limit_events 快照已保存：{path}")
    return len(out)


# ---------------------------------------------------------------------------
# 候选池 & 1 分钟线
# ---------------------------------------------------------------------------
def build_candidates(pools: dict, con, iso: str) -> list[str]:
    cands: set[str] = set()
    for key in ("zt", "zb", "dt"):
        for it in pools.get(key, []) or []:
            cands.add(to_symbol(it.get("c")))
    # 上一交易日高标（连板最高两档）
    try:
        prev = con.execute(
            "select max(trade_date) from limit_events "
            "where trade_date < CAST(? AS DATE) and limit_type = '涨停'", [iso]
        ).fetchone()[0]
        if prev:
            mx = con.execute(
                "select max(consecutive_limits) from limit_events "
                "where trade_date = CAST(? AS DATE) and limit_type = '涨停'", [str(prev)]
            ).fetchone()[0]
            if mx and int(mx) >= 2:
                th = max(2, int(mx) - 1)
                rows = con.execute(
                    "select distinct symbol from limit_events "
                    "where trade_date = CAST(? AS DATE) and limit_type = '涨停' and consecutive_limits >= ?",
                    [str(prev), th],
                ).fetchall()
                cands |= {r[0] for r in rows}
    except Exception as exc:  # noqa: BLE001
        log(f"读取昨日高标失败（忽略）：{exc!r}")
    return sorted(cands)


def fetch_minute_eastmoney(sess, symbol: str, iso: str, args,
                           retries: int | None = None, timeout: float | None = None) -> pd.DataFrame:
    """东财 1 分钟 K 线（klt=1，仅返回最新交易日约 240 根）。volume 单位手→股。"""
    params = {
        "secid": to_secid(symbol), "klt": "1", "fqt": "0",
        "lmt": "500", "end": "20500101",
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
    }
    j = http_get_json(sess, KLINE_URL, params,
                      retries if retries is not None else args.retries,
                      args.backoff, timeout if timeout is not None else args.timeout)
    klines = (j.get("data") or {}).get("klines") or []
    fetched_at = pd.Timestamp.now(tz="Asia/Shanghai")
    rows = []
    for k in klines:
        parts = str(k).split(",")
        if len(parts) < 7:
            continue
        ts = pd.Timestamp(parts[0])
        if str(ts.date()) != iso:
            continue  # 只保留目标交易日
        rows.append(dict(
            symbol=symbol, trade_date=ts.date(), bar_time=ts, frequency="1m",
            open=_num(parts[1]), high=_num(parts[3]), low=_num(parts[4]),
            close=_num(parts[2]),
            volume=int(round(float(parts[5]) * 100)),   # 手 → 股
            amount=_num(parts[6]),
            source=MINUTE_SOURCE, data_version="v1", fetched_at=fetched_at,
        ))
    return pd.DataFrame(rows, columns=MINUTE_COLS)


def fetch_minute_sina(sess, symbol: str, iso: str, args) -> pd.DataFrame:
    """新浪 1 分钟 K 线（scale=1，datalen=1023 ≈ 最近 4–5 个交易日），OHLC + 成交量(股) + 成交额(元)。"""
    code, ex = symbol.split(".")
    sina_sym = {"SH": "sh", "SZ": "sz", "BJ": "bj"}.get(ex, "sz") + code
    arr = http_get_json(
        sess, SINA_URL,
        {"symbol": sina_sym, "scale": "1", "datalen": "1023"},
        args.retries, args.backoff, args.timeout,
    )
    if not isinstance(arr, list):
        raise RuntimeError(f"新浪返回格式异常：{str(arr)[:120]}")
    fetched_at = pd.Timestamp.now(tz="Asia/Shanghai")
    rows = []
    for x in arr:
        day = str(x.get("day", ""))
        if not day.startswith(iso):
            continue
        ts = pd.Timestamp(day)
        rows.append(dict(
            symbol=symbol, trade_date=ts.date(), bar_time=ts, frequency="1m",
            open=_num(x.get("open")), high=_num(x.get("high")),
            low=_num(x.get("low")), close=_num(x.get("close")),
            volume=int(round(float(x.get("volume") or 0))),   # 股
            amount=_num(x.get("amount")),
            source=MINUTE_SOURCE_SINA, data_version="v1", fetched_at=fetched_at,
        ))
    return pd.DataFrame(rows, columns=MINUTE_COLS)


def fetch_minute_one(sess, symbol: str, iso: str, args,
                     allow_em: bool = True) -> pd.DataFrame:
    """抓一只股票的 1 分钟线：东财优先（若可用），失败自动切新浪兜底。"""
    errors = []
    if allow_em and args.minute_source != "sina":
        try:
            df = fetch_minute_eastmoney(
                sess, symbol, iso, args,
                retries=2 if args.minute_source == "auto" else args.retries,
                timeout=min(args.timeout, 10.0),
            )
            if len(df):
                return df
            errors.append("eastmoney:无当日数据")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"eastmoney:{exc!r}")
    if args.minute_source != "eastmoney":
        try:
            df = fetch_minute_sina(sess, symbol, iso, args)
            if len(df):
                return df
            errors.append("sina:无当日数据")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"sina:{exc!r}")
    raise RuntimeError("; ".join(errors))


def fetch_minutes(sess, symbols: list[str], iso: str, args, cache_dir: str) -> pd.DataFrame:
    os.makedirs(cache_dir, exist_ok=True)
    ymd = iso.replace("-", "")
    cache_path = os.path.join(cache_dir, f"minute_{ymd}.csv")
    if os.path.exists(cache_path) and not args.force:
        cached = pd.read_csv(cache_path, dtype={"symbol": str}, encoding="utf-8-sig")
        cached["bar_time"] = pd.to_datetime(cached["bar_time"])
        cached["trade_date"] = pd.to_datetime(cached["trade_date"]).dt.date
        done = set(cached["symbol"].unique())
        log(f"分钟线缓存：{cache_path}，已有 {len(done)} 只 / {len(cached)} 根")
    else:
        cached = pd.DataFrame(columns=MINUTE_COLS)
        done = set()

    todo = [s for s in symbols if s not in done]
    log(f"待抓取 1 分钟线：{len(todo)} 只（候选 {len(symbols)} 只，源={args.minute_source}）")
    parts = [cached] if len(cached) else []
    ok, fail = 0, []
    em_disabled = (args.minute_source == "sina")
    em_fail_streak = 0
    for i, sym in enumerate(todo, 1):
        try:
            df1 = fetch_minute_one(sess, sym, iso, args, allow_em=not em_disabled)
            if len(df1) == 0:
                raise RuntimeError("无当日分钟数据")
            parts.append(df1)
            ok += 1
            em_fail_streak = 0 if df1["source"].iloc[0] == MINUTE_SOURCE else em_fail_streak
            if i % 10 == 0 or i == len(todo):
                log(f"  [{i}/{len(todo)}] 已抓取 {ok} 只（最新 {sym} {len(df1)} 根，源 {df1['source'].iloc[0]}）")
        except Exception as exc:  # noqa: BLE001
            fail.append((sym, str(exc)))
            log(f"  [{i}/{len(todo)}] {sym} 失败：{exc!r}")
            if not em_disabled and "eastmoney:" in str(exc):
                em_fail_streak += 1
                if em_fail_streak >= 2 and args.minute_source == "auto":
                    em_disabled = True
                    log("  东财 1m 接口连续失败，本批剩余股票直接走新浪 1m 源")
        # 每只抓完即落盘缓存，中断后可续跑
        if parts:
            out = pd.concat(parts, ignore_index=True)
            out.to_csv(cache_path, index=False, encoding="utf-8-sig")
        polite_sleep(args.delay)

    out = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=MINUTE_COLS)
    if len(out):
        out = out.drop_duplicates(subset=["symbol", "bar_time"], keep="last")
    log(f"分钟线完成：成功 {ok} 只，失败 {len(fail)} 只，缓存共 {out.symbol.nunique() if len(out) else 0} 只 / {len(out)} 根")
    if fail:
        log("失败列表：" + "，".join(f"{s}({m[:60]})" for s, m in fail[:10]))
    return out


def write_minute_bars(con, df: pd.DataFrame, iso: str, store_dir: str) -> int:
    """保存当日 minute_bars 快照（parquet，幂等覆盖当日文件）。"""
    if len(df) == 0:
        return 0
    out = df.copy()[MINUTE_COLS]
    out["bar_time"] = pd.to_datetime(out["bar_time"])
    out["trade_date"] = pd.to_datetime(out["trade_date"]).dt.date
    out["volume"] = pd.to_numeric(out["volume"], errors="coerce").astype("Int64")
    for c in ("open", "high", "low", "close", "amount"):
        out[c] = pd.to_numeric(out[c], errors="coerce")
    if "fetched_at" not in out.columns:
        out["fetched_at"] = pd.Timestamp.now(tz="UTC")
    else:
        out["fetched_at"] = pd.to_datetime(out["fetched_at"], errors="coerce", utc=True)
        out["fetched_at"] = out["fetched_at"].fillna(pd.Timestamp.now(tz="UTC"))
    out = out.drop_duplicates(subset=["symbol", "bar_time"], keep="last")
    path = save_table_snapshot(out, store_dir, "minute_bars", iso)
    log(f"minute_bars 快照已保存：{path}")
    return len(out)


def _table_source(con, store_dir: str, table: str, iso: str) -> str:
    """返回 iso 当日数据的可查询源：优先数据湖视图（当日有数据），
    为空/视图不存在时回退直读本地 intraday_lake/<table> parquet。"""
    try:
        n = con.execute(
            f"select count(*) from {table} where trade_date = CAST(? AS DATE)", [iso]
        ).fetchone()[0]
        if n and n > 0:
            return table
    except Exception:  # noqa: BLE001
        pass
    p = os.path.join(store_dir, table, f"trade_date={iso}.parquet")
    if os.path.exists(p):
        return f"read_parquet('{p.replace(os.sep, '/')}')"
    d = os.path.join(store_dir, table)
    if os.path.isdir(d) and any(f.endswith(".parquet") for f in os.listdir(d)):
        glob_p = os.path.join(d, "*.parquet").replace("\\", "/")
        return f"read_parquet('{glob_p}', union_by_name = true)"
    return table


def update_screener_performance(con, iso: str, store_dir: str) -> int:
    """盘后回填当日选股结果（screener_results，trade_date=iso）的涨跌情况：
    自 daily_bars 取当日行情算 open_pct/chg_pct，自 limit_events 取涨停/炸板/跌停状态，
    合并后写回 intraday_lake/screener_results/trade_date=<iso>.parquet（保留全部选股列，幂等覆盖）。"""
    src = _table_source(con, store_dir, "screener_results", iso)
    try:
        sel = con.execute(
            f"select * from {src} where trade_date = CAST(? AS DATE)", [iso]
        ).fetchdf()
    except Exception as exc:  # noqa: BLE001
        log(f"读取 screener_results[{iso}] 失败（跳过选股涨幅回填）：{exc!r}")
        return 0
    if sel is None or len(sel) == 0:
        log(f"screener_results 无 {iso} 选股记录，跳过选股涨幅回填")
        return 0
    sel["symbol"] = sel["symbol"].astype(str)

    try:
        bars = con.execute(
            "select symbol, open, high, low, close, pre_close from daily_bars "
            "where trade_date = CAST(? AS DATE)", [iso],
        ).fetchdf()
    except Exception as exc:  # noqa: BLE001
        log(f"读取 daily_bars[{iso}] 失败（跳过选股涨幅回填）：{exc!r}")
        return 0
    if bars is None or len(bars) == 0:
        log(f"警告：daily_bars 暂无 {iso} 行情，选股涨幅未回填（可稍后重跑 fetch_intraday.py --date {iso.replace('-', '')}）")
        return 0
    bars["symbol"] = bars["symbol"].astype(str)
    bars = bars.drop_duplicates("symbol").set_index("symbol")
    if bars["pre_close"].isna().any():
        prev = con.execute(
            "select symbol, close from daily_bars "
            "where trade_date = (select max(trade_date) from daily_bars where trade_date < CAST(? AS DATE))",
            [iso],
        ).fetchdf()
        prev_map = dict(zip(prev["symbol"].astype(str), prev["close"]))
        bars["pre_close"] = bars["pre_close"].fillna(pd.Series(prev_map))

    status_map: dict[str, str] = {}
    le_src = _table_source(con, store_dir, "limit_events", iso)
    try:
        for sy, lt in con.execute(
            f"select symbol, limit_type from {le_src} where trade_date = CAST(? AS DATE)", [iso]
        ).fetchall():
            status_map.setdefault(str(sy), str(lt or ""))
    except Exception as exc:  # noqa: BLE001
        log(f"读取 limit_events[{iso}] 失败（选股状态留空）：{exc!r}")

    out = sel.drop(columns=[c for c in SCREENER_PERF_COLS if c in sel.columns])
    b = bars.reset_index()[["symbol", "open", "high", "low", "close", "pre_close"]].rename(
        columns={"open": "perf_open", "high": "perf_high", "low": "perf_low",
                 "close": "perf_close", "pre_close": "perf_pc"})
    out = out.merge(b, on="symbol", how="left")
    out["open_pct"] = (out["perf_open"] / out["perf_pc"] - 1.0) * 100.0
    out["chg_pct"] = (out["perf_close"] / out["perf_pc"] - 1.0) * 100.0
    out["status"] = out["symbol"].map(status_map).fillna("—")
    no_bar = out["perf_close"].isna()
    out.loc[no_bar, "status"] = "停牌"
    if not status_map and len(out):
        # limit_events 当日无记录（历史日无三池快照 / 抓取失败）→ 用 daily_bars 按涨跌停价口径推导状态
        try:
            fb = con.execute(
                "select b.symbol, i.list_date from daily_bars b "
                "left join instruments i on i.symbol = b.symbol "
                "where b.trade_date = CAST(? AS DATE)", [iso],
            ).fetchdf()
            ld_map = {str(s): v for s, v in zip(fb["symbol"], pd.to_datetime(fb["list_date"], errors="coerce"))}
            day_ts = pd.Timestamp(iso)
            eps = 0.005
            n_stat = 0
            for i, r in out[~no_bar].iterrows():
                ld = ld_map.get(str(r["symbol"]))
                if ld is not None and pd.notna(ld) and (day_ts - ld).days <= 10:
                    continue  # 新股上市 10 个自然日内不计涨跌停
                lp = limit_ratio(str(r["symbol"]), str(r.get("name") or ""))
                pc = float(r["perf_pc"])
                up = math.floor(pc * (1 + lp) * 100 + 0.5) / 100.0
                dn = math.floor(pc * (1 - lp) * 100 + 0.5) / 100.0
                cl = float(r["perf_close"])
                hi = float(r["perf_high"]) if pd.notna(r.get("perf_high")) else float("nan")
                st = "—"
                if abs(cl - up) < eps:
                    st = "涨停"
                elif abs(cl - dn) < eps:
                    st = "跌停"
                elif pd.notna(hi) and hi >= up - eps:
                    st = "炸板"
                if st != "—":
                    out.at[i, "status"] = st
                    n_stat += 1
            log(f"limit_events[{iso}] 无记录 → 用 daily_bars 推导选股状态 {n_stat} 条（涨停/跌停/炸板）")
        except Exception as exc:  # noqa: BLE001
            log(f"daily_bars 推导选股状态失败（状态留空）：{exc!r}")
    out["perf_updated_at"] = pd.Timestamp.now(tz="Asia/Shanghai")

    path = save_table_snapshot(out, store_dir, "screener_results", iso)
    log(f"screener_results 快照已更新（含当日涨幅）：{path}")
    valid = out["chg_pct"].dropna()
    if len(valid):
        log(f"screener_results[{iso}] 选股涨幅回填 {len(out)} 只（有效 {len(valid)}）："
            f"上涨 {int((valid > 0.005).sum())} / 下跌 {int((valid < -0.005).sum())} / "
            f"平盘 {int((valid.abs() <= 0.005).sum())}，平均 {valid.mean():+.2f}%")
    else:
        log(f"screener_results[{iso}] 选股涨幅回填 {len(out)} 只：均无当日行情（停牌）")
    return len(out)


# ---------------------------------------------------------------------------
def main() -> int:
    ap = argparse.ArgumentParser(description="盘后拉取东财三池 + 候选股 1 分钟线写入数据湖")
    ap.add_argument("--db", default=DB_DEFAULT, help="CNEquity duckdb 路径")
    ap.add_argument("--date", default=None, help="交易日 YYYYMMDD 或 YYYY-MM-DD；默认今天（非交易日退回最近交易日）")
    ap.add_argument("--delay", type=float, default=0.35, help="请求间隔秒（默认 0.35）")
    ap.add_argument("--retries", type=int, default=3, help="失败重试次数（默认 3）")
    ap.add_argument("--backoff", type=float, default=1.0, help="重试退避基数秒（默认 1.0，指数退避）")
    ap.add_argument("--timeout", type=float, default=15.0, help="单请求超时秒")
    ap.add_argument("--cache-dir", default=CACHE_DEFAULT, help="本地缓存目录")
    ap.add_argument("--store-dir", default=STORE_DEFAULT,
                    help="parquet 存储目录（默认脚本目录 intraday_lake；用于注册 limit_events/minute_bars 视图）")
    ap.add_argument("--force", action="store_true", help="忽略缓存重新抓取")
    ap.add_argument("--skip-minutes", action="store_true", help="跳过 1 分钟线抓取")
    ap.add_argument("--skip-pools", action="store_true", help="跳过三池抓取（仅抓分钟线）")
    ap.add_argument("--minute-source", choices=["auto", "eastmoney", "sina"], default="auto",
                    help="1m 分钟线源：auto=东财优先、失败/连续失败自动切新浪；eastmoney / sina 强制单一源")
    args = ap.parse_args()

    con = duckdb.connect(args.db)
    # 法定节假日/非交易日跳过（与开盘情绪速报一致）：未显式指定 --date 时检查"今天"
    if not args.date:
        try:
            _today = dt.date.today().isoformat()
            _row = con.execute(
                "select is_trading from trading_calendar where trade_date = CAST(? AS DATE)", [_today]
            ).fetchone()
            if _row is not None and not bool(_row[0]):
                log(f"{_today} 非交易日（休市），跳过当日三池与分钟线抓取")
                con.close()
                return 0
        except Exception as exc:  # noqa: BLE001
            log(f"交易日历检查失败（继续）：{exc!r}")
    iso = resolve_trade_date(con, args.date)
    log(f"db={args.db}")
    log(f"目标交易日={iso}  cache={args.cache_dir}  store={args.store_dir}")

    # 先确保历史 parquet 已注册为视图（首次运行无 parquet 时自动跳过）
    try:
        ensure_lake_views(con, args.store_dir)
    except Exception as exc:  # noqa: BLE001
        log(f"注册历史视图失败（继续）：{exc!r}")

    sess = requests.Session()
    sess.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "Referer": "https://quote.eastmoney.com/",
    })

    pools = {} if args.skip_pools else fetch_pools(sess, iso, args, args.cache_dir)
    qd = str(pools.get("_qdate") or "")
    if not args.skip_pools and len(qd) == 8 and qd != iso.replace("-", ""):
        actual = f"{qd[:4]}-{qd[4:6]}-{qd[6:]}"
        log(f"接口返回的实际交易日为 {actual}（请求 {iso}，非交易日请求会返回上一交易日数据），按 {actual} 入库")
        iso = actual
    n_total = sum(len(pools.get(k, []) or []) for k in ("zt", "zb", "dt"))
    if not args.skip_pools and n_total == 0:
        log("三个池均无数据（可能为非交易日或接口异常），不写库，退出")
        return 2

    if not args.skip_pools:
        fetched_at = pd.Timestamp.now(tz="Asia/Shanghai")
        le = build_limit_events(pools, iso, fetched_at)
        n_le = write_limit_events(con, le, iso, args.store_dir, fetched_at)
        by_type = le["limit_type"].value_counts().to_dict() if len(le) else {}
        log(f"limit_events 保存 {n_le} 行：{by_type}")

    if not args.skip_minutes:
        cands = build_candidates(pools, con, iso)
        log(f"候选池 {len(cands)} 只（三池 ∪ 昨日高标）")
        mb = fetch_minutes(sess, cands, iso, args, args.cache_dir)
        n_mb = write_minute_bars(con, mb, iso, args.store_dir)
        log(f"minute_bars 保存 {n_mb} 根 / {mb['symbol'].nunique() if len(mb) else 0} 只")

    # 盘后统计当日选股结果个股涨幅，回填到数据湖 screener_results（不改动选股列）
    try:
        update_screener_performance(con, iso, args.store_dir)
    except Exception as exc:  # noqa: BLE001
        log(f"选股涨幅回填失败（忽略）：{exc!r}")

    # 把新写出的 parquet 注册为数据湖视图，并做一次回读校验
    ensure_lake_views(con, args.store_dir)
    try:
        r1 = con.execute(
            "select limit_type, count(*) as n from limit_events where trade_date = CAST(? AS DATE) group by 1 order by 1",
            [iso],
        ).fetchall()
        r2 = con.execute(
            "select count(*) as bars, count(distinct symbol) as syms, min(bar_time), max(bar_time) "
            "from minute_bars where trade_date = CAST(? AS DATE) and frequency = '1m'", [iso],
        ).fetchone()
        log(f"回读校验 limit_events[{iso}]：{r1}")
        log(f"回读校验 minute_bars[{iso}]：bars={r2[0]} symbols={r2[1]} 时间范围={r2[2]} ~ {r2[3]}")
    except Exception as exc:  # noqa: BLE001
        log(f"回读校验失败：{exc!r}")
    try:
        r3 = con.execute(
            "select count(*) as n from screener_results where trade_date = CAST(? AS DATE)", [iso],
        ).fetchone()
        try:
            r4 = con.execute(
                "select count(chg_pct) from screener_results where trade_date = CAST(? AS DATE)", [iso],
            ).fetchone()
            perf_txt = r4[0]
        except Exception:  # noqa: BLE001
            perf_txt = "—（尚无表现列）"
        log(f"回读校验 screener_results[{iso}]：rows={r3[0]} perf_filled={perf_txt}")
    except Exception as exc:  # noqa: BLE001
        log(f"回读校验 screener_results[{iso}] 跳过：{exc!r}")

    con.close()
    log("完成")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
