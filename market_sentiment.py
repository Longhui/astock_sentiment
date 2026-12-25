#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""A股短线情绪日报（广发证券短线情绪指标体系）

数据来源：CNE 数据湖 daily_bars / instruments（日线级别，收盘后定稿）。
由于数据湖暂无涨停事件/连板/分钟线表，本脚本由日线自行推导：
  - 涨停/跌停：按板块涨跌幅限制（主板10% / 创业板·科创板20% / 北交所30% / ST 5%）
    计算涨跌停价（四舍五入到分），收盘价等于涨跌停价即判定；
  - 炸板：盘中最高价触及涨停价但收盘未封住；
  - 连板：连续涨停天数（streak）；
  - 大面股：日内最高价到收盘回撤 >= 10%；
  - 昨日涨停股今日平均涨幅（溢价，近似"连板指数"）：昨日涨停的股票今日涨跌幅均值；
  - 各梯队晋级率：昨日 N 板 → 今日 (N+1) 板 的晋级比例；
  - 当日选股表现：读取 CNE 数据湖 screener_results 表（trade_date=当日；名单由 07:00 stock_screener
    写入，当日涨幅由 21:00 fetch_intraday 回填，未回填的行用当日 daily_bars 兜底），
    统计全部入选股当日的开盘涨幅、涨跌幅、涨跌家数与涨停/跌停情况。

情绪周期阶段：启动 / 发酵 / 高潮 / 分歧 / 退潮（规则判定见 classify_stage）。
输出：情绪日报_<asof>.md、情绪面板_<asof>.csv（近 15 日面板）、数据湖 market_sentiment_daily
（intraday_lake/market_sentiment_daily/trade_date=<asof>.parquet + duckdb 视图），并打印日报。

用法：
  python market_sentiment.py
  python market_sentiment.py --asof 2026-12-17
  python market_sentiment.py --outdir D:/reports
"""
from __future__ import annotations

import argparse
import os
import re
import smtplib
import ssl
import sys
from email.message import EmailMessage
from email.utils import formataddr
from html import escape

import duckdb
import numpy as np
import pandas as pd

DB_DEFAULT = r"F:\work\ai-berkshire\data\cnequity\duckdb\cnequity.duckdb"


# ----------------------------------------------------------------------------
# 基础数据处理
# ----------------------------------------------------------------------------
def limit_ratio(symbol: str, name: str) -> float:
    """按板块/是否 ST 返回涨跌停幅度。"""
    if symbol.startswith(("300", "301", "688", "689")):
        return 0.20
    if symbol.startswith(("8", "920", "4")):
        return 0.30
    return 0.05 if "ST" in str(name).upper() else 0.10


def _consecutive_true(s: pd.Series) -> pd.Series:
    out, c = [], 0
    for x in s.to_numpy():
        c = c + 1 if x else 0
        out.append(c)
    return pd.Series(out, index=s.index)


def load_and_annotate(con, asof: str, days: int) -> pd.DataFrame:
    df = con.execute(f"""
        with d as (
          select distinct trade_date from daily_bars
          where trade_date <= DATE '{asof}'
          order by trade_date desc limit {int(days)}
        )
        select b.symbol, b.trade_date, b.open, b.high, b.low, b.close, b.pre_close,
               b.volume, b.amount, i.name, i.list_date
        from daily_bars b
        join d using(trade_date)
        join instruments i on i.symbol = b.symbol
        where i.asset_type = 'stock' and b.close is not null and b.close > 0
    """).fetchdf()
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    df["list_date"] = pd.to_datetime(df["list_date"], errors="coerce")
    df = df.sort_values(["symbol", "trade_date"]).reset_index(drop=True)

    # 前收盘：优先 pre_close，缺失用上一交易日 close 兜底
    df["pc"] = df["pre_close"].fillna(df.groupby("symbol")["close"].shift(1))
    df = df[df["pc"] > 0].copy()

    ratios = np.array([limit_ratio(s, n) for s, n in zip(df["symbol"], df["name"])])
    up = np.floor(df["pc"].to_numpy() * (1 + ratios) * 100 + 0.5) / 100
    dn = np.floor(df["pc"].to_numpy() * (1 - ratios) * 100 + 0.5) / 100
    df["up_limit"] = up
    df["dn_limit"] = dn

    eps = 0.005
    # 新股上市初期无涨跌幅限制（前 10 个自然日不计入涨跌停统计）
    new_ipo = df["list_date"].notna() & ((df["trade_date"] - df["list_date"]).dt.days <= 10)
    df["is_zt"] = (np.abs(df["close"].to_numpy() - up) < eps) & ~new_ipo.to_numpy()
    df["is_dt"] = (np.abs(df["close"].to_numpy() - dn) < eps) & ~new_ipo.to_numpy()
    touched = df["high"].to_numpy() >= up - eps
    df["touched_up"] = touched & ~new_ipo.to_numpy()
    df["zhaban"] = df["touched_up"] & ~df["is_zt"]
    df["chg_pct"] = (df["close"] / df["pc"] - 1.0) * 100.0
    df["drawdown"] = (df["high"] - df["close"]) / df["high"] * 100.0
    df["big_mian"] = (df["drawdown"] >= 10.0) & ~df["is_zt"]
    df["streak"] = df.groupby("symbol", sort=False)["is_zt"].transform(_consecutive_true)
    return df


# ----------------------------------------------------------------------------
# 单日指标
# ----------------------------------------------------------------------------
def day_metrics(day: pd.DataFrame, prev: pd.DataFrame | None) -> dict:
    zt = day[day["is_zt"]]
    dt = day[day["is_dt"]]
    zb = day[day["zhaban"]]
    big = day[day["big_mian"]]
    dist = zt["streak"].value_counts().sort_index()
    max_board = int(zt["streak"].max()) if len(zt) else 0
    lianban = int((zt["streak"] >= 2).sum())
    zt_n, zb_n, dt_n = len(zt), len(zb), len(dt)
    zhaban_rate = zb_n / (zt_n + zb_n) * 100 if (zt_n + zb_n) else 0.0

    amt_trillion = float(day["amount"].sum()) / 1e12
    # 数据湖个别日期 amount 缺失（如 2026-12-07 仅 285 亿），低于 0.3 万亿视为缺失
    if amt_trillion < 0.3:
        amt_trillion = float("nan")
    m = dict(
        date=str(day["trade_date"].iloc[0].date()),
        amount=amt_trillion,                                # 万亿元（缺失为 NaN）
        zt_count=zt_n, dt_count=dt_n, zhaban_count=zb_n,
        zhaban_rate=round(zhaban_rate, 1),
        touched_count=int(day["touched_up"].sum()),
        big_mian=int(len(big)),
        lianban_count=lianban,
        max_board=max_board,
        ladder={int(k): int(v) for k, v in dist.items()},
        up_count=int((day["chg_pct"] > 0).sum()),
        down_count=int((day["chg_pct"] < 0).sum()),
        median_chg=float(day["chg_pct"].median()),
        premium=float("nan"), premium_median=float("nan"), premium_win=float("nan"),
        lb_premium=float("nan"),
        promotion=float("nan"),
        tiers={},
        top_boards=[],   # [(symbol, name, streak)]
    )
    if len(zt):
        top = zt.sort_values("streak", ascending=False).head(8)
        m["top_boards"] = [(r.symbol, r["name"], int(r.streak)) for _, r in top.iterrows()
                           if r.streak >= max(2, max_board - 1)]

    if prev is not None and len(prev):
        prev_zt = prev[prev["is_zt"]]
        prev_syms = set(prev_zt["symbol"])
        today_prev_zt = day[day["symbol"].isin(prev_syms)]
        if len(today_prev_zt):
            m["premium"] = float(today_prev_zt["chg_pct"].mean())
            m["premium_median"] = float(today_prev_zt["chg_pct"].median())
            m["premium_win"] = float((today_prev_zt["chg_pct"] > 0).mean() * 100)
        prev_lb_syms = set(prev_zt.loc[prev_zt["streak"] >= 2, "symbol"])
        today_lb = day[day["symbol"].isin(prev_lb_syms)]
        if len(today_lb):
            m["lb_premium"] = float(today_lb["chg_pct"].mean())
        if len(prev_zt):
            # 总晋级率：昨日涨停今日仍涨停 / 昨日涨停数
            today_map = day.set_index("symbol")
            prev_list = prev_zt[["symbol", "streak"]].copy()
            prev_list["still_zt"] = prev_list["symbol"].map(
                today_map["is_zt"].to_dict()).fillna(False).astype(bool)
            m["promotion"] = float(prev_list["still_zt"].mean() * 100)
            tiers = {}
            for k in sorted(prev_list["streak"].unique()):
                sub = prev_list[prev_list["streak"] == k]
                if len(sub) >= 1:
                    tiers[int(k)] = dict(total=int(len(sub)),
                                         promoted=int(sub["still_zt"].sum()),
                                         rate=round(float(sub["still_zt"].mean() * 100), 1))
            m["tiers"] = tiers
    return m


# ----------------------------------------------------------------------------
# 评分与阶段判定
# ----------------------------------------------------------------------------
def score_sentiment(m: dict, base_promo: float) -> float:
    """0-100 情绪温度分（六维加权 + 风险扣分）。"""
    amt_val = m["amount"] if not pd.isna(m["amount"]) else 1.0
    amt = np.interp(amt_val, [0.7, 1.0, 1.2, 1.5, 1.8], [0, 30, 70, 95, 100])
    zt = np.interp(m["zt_count"], [15, 30, 60, 90, 120], [0, 25, 75, 92, 100])
    h = np.interp(m["max_board"], [1, 2, 3, 4, 5, 7, 10], [0, 15, 35, 55, 80, 95, 100])
    dt = np.interp(m["dt_count"], [0, 5, 10, 15, 20, 30, 50], [100, 90, 80, 55, 25, 5, 0])
    prem = m["premium"]
    if pd.isna(prem):
        prem = -2.0
    prem_s = np.interp(prem, [-4, -1, 0, 1, 3, 5, 8], [0, 15, 30, 50, 80, 95, 100])
    promo = m["promotion"]
    if pd.isna(promo):
        promo_s = 40.0
    else:
        base = base_promo if (base_promo and not pd.isna(base_promo) and base_promo > 0) else 30.0
        promo_s = np.interp(promo / base, [0.4, 0.7, 1.0, 1.3, 1.6], [10, 40, 65, 85, 100])
    score = 0.15 * amt + 0.20 * zt + 0.15 * h + 0.15 * dt + 0.20 * prem_s + 0.15 * promo_s
    # 风险扣分：炸板率飙升 / 大面股扩散
    if m["zhaban_rate"] >= 45:
        score -= 8
    elif m["zhaban_rate"] >= 35:
        score -= 4
    if m["big_mian"] >= 30:
        score -= 8
    elif m["big_mian"] >= 15:
        score -= 4
    return float(np.clip(score, 0, 100))


def classify_stage(m: dict, prev_m: dict | None, score: float, base_promo: float) -> tuple[str, list[str]]:
    """规则判定情绪周期阶段，返回 (阶段, 触发理由)。"""
    reasons: list[str] = []
    zt, dt, h = m["zt_count"], m["dt_count"], m["max_board"]
    prem = m["premium"] if not pd.isna(m["premium"]) else 0.0
    zbr = m["zhaban_rate"]
    promo = m["promotion"] if not pd.isna(m["promotion"]) else 0.0
    base = base_promo if (base_promo and not pd.isna(base_promo) and base_promo > 0) else 30.0

    # 1) 退潮：亏钱效应显著 / 跌停扩散 / 涨停冰点
    tui_reasons = []
    if dt >= 20:
        tui_reasons.append(f"跌停 {dt} 家 ≥20（扩散）")
    if prem <= -2:
        tui_reasons.append(f"昨日涨停今日平均 {prem:+.1f}% ≤ -2%（亏钱效应）")
    if zt < 25 and prem < 0:
        tui_reasons.append(f"涨停仅 {zt} 家且溢价为负（冰点）")
    if tui_reasons:
        return "退潮", tui_reasons

    # 2) 高潮：全面亢奋
    if zt >= 90 and h >= 5 and prem >= 3 and dt <= 10 and zbr < 35:
        return "高潮", [f"涨停 {zt} 家≥90、最高 {h} 板、溢价 {prem:+.1f}%≥3%、跌停 {dt} 家≤10、炸板率 {zbr:.0f}%<35%"]

    # 3) 发酵：各项达标且赚钱效应延续
    if zt >= 60 and h >= 4 and prem >= 2 and dt <= 10 and zbr < 35 and promo >= base * 0.9:
        return "发酵", [f"涨停 {zt} 家≥60、最高 {h} 板≥4、溢价 {prem:+.1f}%≥2%、跌停 {dt} 家≤10、炸板率 {zbr:.0f}%<35%、晋级率 {promo:.0f}%≥中枢 {base:.0f}%"]

    # 4) 分歧：获利盘兑现、炸板/大面多，或高标断板
    fen_reasons = []
    if zbr >= 38:
        fen_reasons.append(f"炸板率 {zbr:.0f}%≥38%（封板质量差）")
    if m["big_mian"] >= 15:
        fen_reasons.append(f"大面股 {m['big_mian']} 家≥15（追高亏钱）")
    if zt >= 50 and prem < 1:
        fen_reasons.append(f"涨停 {zt} 家但昨日涨停溢价仅 {prem:+.1f}%（接力意愿弱）")
    if prev_m and prev_m["max_board"] > h and prev_m["max_board"] >= 4:
        fen_reasons.append(f"高度从 {prev_m['max_board']} 板降到 {h} 板（高标断板）")
    if zt >= 90:
        fen_reasons.append(f"涨停 {zt} 家≥90 但未达高潮（高度 {h} 板 / 溢价 {prem:+.1f}%）")
    if fen_reasons:
        return "分歧", fen_reasons

    # 5) 启动：低位修复、涨停回暖但尚未形成大级别
    start_reasons = []
    if prev_m and zt >= prev_m["zt_count"] * 1.15 and zt >= 30:
        start_reasons.append(f"涨停 {prev_m['zt_count']}→{zt} 家，明显回暖")
    if zt >= 30 and prem >= 0 and zbr < 35 and h <= 4:
        start_reasons.append(f"涨停 {zt} 家、溢价 {prem:+.1f}%≥0、炸板率 {zbr:.0f}%<35%、高度 {h} 板尚低（修复初期）")
    if start_reasons:
        return "启动", start_reasons

    # 兜底：按温度分
    if score >= 65:
        return "发酵", [f"情绪温度 {score:.0f} 分，指标中上但未完全达标"]
    if score <= 30:
        return "退潮", [f"情绪温度 {score:.0f} 分，整体低迷"]
    return "分歧", [f"情绪温度 {score:.0f} 分，多空分歧"]


# ----------------------------------------------------------------------------
# 尾盘分时信号（minute_bars 1m + limit_events）
# ----------------------------------------------------------------------------
def compute_tail_signals(con, iso: str, day_df: pd.DataFrame, prev_m: dict | None,
                         tail_start: str = "14:30") -> dict | None:
    """基于 minute_bars(1m) + limit_events 计算尾盘 14:30 后的分时信号。
    当日无分钟数据时返回 None（上层退回日线代理）。"""
    base_dir = os.path.dirname(os.path.abspath(__file__))

    def _lake_source(name: str) -> str:
        """优先数据湖视图；若为空（可能被数据湖刷新重置成占位视图）→ 回退直读 intraday_lake parquet。"""
        try:
            n = con.execute(
                f"select count(*) from {name} where trade_date = CAST(? AS DATE)", [iso]
            ).fetchone()[0]
            if n and n > 0:
                return name
        except Exception:  # noqa: BLE001
            pass
        d = os.path.join(base_dir, "intraday_lake", name)
        if os.path.isdir(d) and any(f.endswith(".parquet") for f in os.listdir(d)):
            glob = os.path.join(d, "*.parquet").replace("\\", "/")
            return f"read_parquet('{glob}', union_by_name = true)"
        return name

    mb_src = _lake_source("minute_bars")
    le_src = _lake_source("limit_events")
    try:
        mb = con.execute(f"""
            select symbol, bar_time, high, low, close, volume, amount, source
            from {mb_src}
            where trade_date = CAST(? AS DATE) and frequency = '1m'
            order by symbol, bar_time
        """, [iso]).fetchdf()
    except Exception:  # noqa: BLE001
        return None
    if mb is None or len(mb) == 0:
        return None
    mb["bar_time"] = pd.to_datetime(mb["bar_time"])

    try:
        le = con.execute(f"""
            select symbol, limit_type, seal_amount, amount_at_limit, first_limit_time,
                   last_limit_time, open_count, consecutive_limits
            from {le_src} where trade_date = CAST(? AS DATE)
        """, [iso]).fetchdf()
    except Exception:  # noqa: BLE001
        le = None

    day_idx = day_df.set_index("symbol")
    le_map: dict[str, pd.Series] = {}
    if le is not None and len(le):
        le_map = {r["symbol"]: r for _, r in le.iterrows()}
    name_map = dict(zip(day_df["symbol"], day_df["name"]))
    try:
        for sy, nm in con.execute("select symbol, name from instruments").fetchall():
            name_map.setdefault(sy, nm)
    except Exception:  # noqa: BLE001
        pass
    tail_ts = pd.Timestamp(f"{iso} {tail_start}:00").to_datetime64()
    info: dict[str, dict] = {}
    incomplete: list[str] = []
    for sym, g in mb.groupby("symbol", sort=False):
        drow = day_idx.loc[sym] if sym in day_idx.index else None
        le_row = le_map.get(sym)
        if drow is None and (le_row is None
                             or str(le_row.get("limit_type")) not in ("涨停", "炸板")):
            continue
        if drow is not None:
            up = float(drow["up_limit"])
            final_zt = bool(drow["is_zt"])
            zhaban_today = bool(drow["zhaban"])
            chg_pct = float(drow["chg_pct"])
            streak = int(drow["streak"]) if pd.notna(drow.get("streak", np.nan)) else 0
            nm_s = str(drow["name"])
        else:
            # 日线尚未入库/缺失：用分钟线最高价近似涨停价（涨停/炸板池股票盘中都摸过涨停）
            up = round(float(g["high"].max()), 2)
            final_zt = str(le_row.get("limit_type")) == "涨停"
            zhaban_today = str(le_row.get("limit_type")) == "炸板"
            chg_pct = float("nan")
            streak = (int(le_row["consecutive_limits"])
                      if pd.notna(le_row.get("consecutive_limits")) else 0)
            nm_s = str(name_map.get(sym, sym))
        if not np.isfinite(up) or up <= 0:
            continue
        g = g.sort_values("bar_time")
        ts = g["bar_time"].to_numpy()
        close = g["close"].to_numpy(dtype=float)
        high = g["high"].to_numpy(dtype=float)
        amt = g["amount"].to_numpy(dtype=float)
        if len(g) < 200:
            incomplete.append(sym)
        at_lim = close >= up - 0.005
        touched = high >= up - 0.005
        pre = ts <= tail_ts
        tail = ~pre
        sealed_1430 = bool(pre.any() and at_lim[pre][-1])
        tail_at = at_lim[tail]
        tail_touched = touched[tail]
        tail_broken = bool(sealed_1430 and tail.any() and (~tail_at).any())
        resealed = bool(tail_broken and final_zt)
        failed = bool(tail_broken and not final_zt)
        touch_fail = bool((not sealed_1430) and tail.any() and tail_touched.any()
                          and (not final_zt) and (not tail_broken))
        first_idx = int(np.argmax(at_lim)) if bool(at_lim.any()) else -1
        first_time = str(pd.Timestamp(ts[first_idx]))[11:19] if first_idx >= 0 else None
        open_cnt = int(np.sum(at_lim[:-1] & ~at_lim[1:])) if len(at_lim) > 1 else 0
        pre_close_last = float(close[pre][-1]) if pre.any() else float(close[0])
        tail_ret = (float(close[-1]) / pre_close_last - 1) * 100 if pre_close_last > 0 else np.nan
        tail_seal_ratio = (float(tail_at.mean() * 100)
                           if (final_zt and tail.any()) else np.nan)
        tail_amt_lim = float(amt[tail][tail_at].sum()) if tail.any() else 0.0
        info[sym] = dict(
            name=nm_s, zt=final_zt, zhaban_today=zhaban_today,
            chg_pct=chg_pct, streak=streak,
            sealed_1430=sealed_1430, tail_broken=tail_broken, resealed=resealed,
            failed=failed, touch_fail=touch_fail, first_time=first_time,
            open_cnt_min=open_cnt, tail_ret=tail_ret,
            tail_seal_ratio=tail_seal_ratio, tail_amt_lim=tail_amt_lim,
        )
    if not info:
        return None

    sealed_1430 = sum(1 for v in info.values() if v["sealed_1430"])
    tail_zhaban = sum(1 for v in info.values() if v["tail_broken"])
    tail_resealed = sum(1 for v in info.values() if v["resealed"])
    tail_failed = sum(1 for v in info.values() if v["failed"])
    tail_touch_fail = sum(1 for v in info.values() if v["touch_fail"])
    close_sealed = sum(1 for v in info.values() if v["zt"])
    if le is not None and len(le):
        zt_den = int((le["limit_type"] == "涨停").sum())
        zb_den = int((le["limit_type"] == "炸板").sum())
    else:
        zt_den = int(day_df["is_zt"].sum())
        zb_den = int(day_df["zhaban"].sum())
    denom = max(1, zt_den + zb_den)
    tail_zhaban_rate = tail_zhaban / denom * 100
    tail_reseal_rate = (tail_resealed / tail_zhaban * 100) if tail_zhaban else float("nan")

    # 封板资金 / 首封时间 / 开板次数：优先 limit_events，日线/分钟线兜底
    le_zt = None
    if le is not None and len(le):
        le_zt = le[le["limit_type"] == "涨停"].copy()
    seal_detail = []
    if le_zt is not None and len(le_zt):
        for _, r in le_zt.iterrows():
            sym = r["symbol"]
            inf = info.get(sym, {})
            nm = inf.get("name") or name_map.get(sym, sym)
            seal_detail.append(dict(
                symbol=sym, name=nm,
                streak=int(r["consecutive_limits"]) if pd.notna(r.get("consecutive_limits")) else 0,
                seal_yi=(float(r["seal_amount"]) / 1e8) if pd.notna(r.get("seal_amount")) else float("nan"),
                first_limit_time=(r.get("first_limit_time") or inf.get("first_time")),
                last_limit_time=r.get("last_limit_time"),
                open_count=(int(r["open_count"]) if pd.notna(r.get("open_count"))
                            else inf.get("open_cnt_min")),
                tail_seal_ratio=inf.get("tail_seal_ratio", float("nan")),
            ))
        seal_detail.sort(key=lambda x: (-(x["seal_yi"] if not pd.isna(x["seal_yi"]) else -1.0),
                                        -x["streak"]))

    # 昨日最高板今日去向（分钟数据可用时给出 14:30 后表现）
    top_fate = []
    if prev_m and prev_m.get("top_boards"):
        pmax = prev_m["max_board"]
        for sym, nm, b in prev_m["top_boards"]:
            if b != pmax:
                continue
            if sym in info:
                inf = info[sym]
                if inf["resealed"]:
                    fate = "尾盘炸板后回封"
                elif inf["failed"]:
                    fate = "尾盘炸板未回封"
                elif inf["zt"]:
                    fate = "继续封板"
                elif inf["zhaban_today"]:
                    fate = "炸板未回封"
                else:
                    fate = "断板"
                top_fate.append(dict(symbol=sym, name=nm, streak=b, fate=fate,
                                     ret_pct=inf["chg_pct"], tail_ret_pct=inf["tail_ret"]))
            elif sym in day_idx.index:
                dr = day_idx.loc[sym]
                if bool(dr["is_zt"]):
                    fate = "继续封板"
                elif bool(dr["zhaban"]):
                    fate = "炸板未回封"
                else:
                    fate = "断板"
                top_fate.append(dict(symbol=sym, name=nm, streak=b, fate=fate,
                                     ret_pct=float(dr["chg_pct"]), tail_ret_pct=float("nan")))

    used_src = mb.loc[mb["symbol"].isin(info.keys()), "source"].dropna()
    return dict(
        available=True, granularity="1m", n_symbols=len(info),
        sources=sorted(set(used_src.unique().tolist())),
        sealed_1430=sealed_1430, tail_zhaban=tail_zhaban,
        tail_resealed=tail_resealed, tail_failed=tail_failed,
        tail_reseal_rate=tail_reseal_rate, tail_zhaban_rate=tail_zhaban_rate,
        tail_touch_fail=tail_touch_fail, seal_detail=seal_detail,
        close_sealed=close_sealed, denom=denom, zt_den=zt_den, zb_den=zb_den,
        top_fate=top_fate, incomplete_symbols=incomplete,
        has_limit_events=bool(le_zt is not None and len(le_zt)),
    )


# ----------------------------------------------------------------------------
# 次日预案
# ----------------------------------------------------------------------------
def next_day_plan(stage: str) -> dict:
    plans = {
        "启动": dict(
            outlook="情绪修复/启动初期，次日看能否放量确认（修复→延续）",
            watch="涨停家数能否升至 60+；连板高度能否突破 4 板；昨日涨停股溢价 ≥2%；成交额能否站上 1.2 万亿",
            action="轻仓试错（1–2 成）：优先低位首板与当日新启动的主线方向，不做高位接力；确认失败即撤",
        ),
        "发酵": dict(
            outlook="情绪延续/发酵，次日大概率继续活跃（延续，盘中或转分歧）",
            watch="涨停家数维持 60+；连板高度维持或抬升（≥5 板）；昨日涨停溢价 ≥2%；晋级率不低于近期中枢；跌停 ≤10 家",
            action="可正常参与（3–5 成）：聚焦主线核心高标与强势连板，去弱留强；分歧低吸不追高，缩量一致加速时谨慎",
        ),
        "高潮": dict(
            outlook="情绪高潮，次日大概率出现分歧/回落（兑现压力加大）",
            watch="炸板率是否骤升；跌停与大面股是否扩散；最高板能否继续封板（一致转分歧信号）；成交额是否放出天量",
            action="逢高兑现为主、不新开高位仓；不追一字/秒板，防高位大面；等分歧充分释放后再看核心反包",
        ),
        "分歧": dict(
            outlook="多空分歧，次日两种可能：核心回封/涨停回升→修复；高标断板/跌停扩散→分歧加剧转退潮",
            watch="昨日最高标杆今日是回封还是跳水；涨停家数能否回到 60+；昨日涨停溢价能否转正 ≥1%；大面股/炸板率是否收敛；跌停家数是否 ≤10",
            action="降仓防守（≤2–3 成）：只做核心低吸、不打高位板；等弱转强（修复确认）再加仓，若高标继续断板则继续减仓",
        ),
        "退潮": dict(
            outlook="退潮延续/防守为主，短线接力资金撤退，易出现连续亏钱效应",
            watch="涨停家数是否止跌回升；跌停与大面股是否收敛；连板高度是否开始重建；昨日涨停溢价是否由负转正；成交额是否止稳",
            action="防守为主（0–1 成或空仓）：不抄底、不打板、不接飞刀；等冰点后的新一轮启动信号（涨停回升 + 高度重建 + 溢价转正）再出手",
        ),
    }
    return plans.get(stage, plans["分歧"])


def rating_row(name: str, value: str, threshold: str, status: str) -> str:
    return f"| {name} | {value} | {threshold} | {status} |"


def status_amt(amt: float) -> str:
    if pd.isna(amt):
        return "—（数据缺失）"
    if amt >= 1.5:
        return "✅ 活跃（≥1.5 万亿）"
    if amt >= 1.2:
        return "✅ 达标（1.2–1.5 万亿）"
    if amt >= 1.0:
        return "⚠️ 偏低（<1.2 万亿）"
    return "❌ 萎缩（防守）"


def status_zt(n: int) -> str:
    if n >= 90:
        return "🔥 过热/高潮（91+）"
    if n >= 60:
        return "✅ 活跃（60–90）"
    if n >= 30:
        return "⚠️ 偏弱（30–59）"
    return "❌ 冰点（<30）"


def status_height(h: int) -> str:
    if h >= 5:
        return "✅ 活跃（≥5 板）"
    if h == 4:
        return "⚠️ 偏低（4 板）"
    return "❌ 压制（≤3 板，防守）"


def status_dt(n: int) -> str:
    if n <= 10:
        return "✅ 正常（≤10 家）"
    if n <= 20:
        return "⚠️ 警惕（11–20 家）"
    return "❌ 扩散（>20 家，防守）"


def status_premium(p: float) -> str:
    if pd.isna(p):
        return "—（无数据）"
    if p >= 3:
        return "✅ 强（≥3%）"
    if p >= 1:
        return "⚠️ 一般（1–3%）"
    if p >= 0:
        return "⚠️ 偏弱（0–1%）"
    return "❌ 亏钱效应（<0）"


def status_promo(promo: float, base: float) -> str:
    if pd.isna(promo):
        return "—（无数据）"
    if promo >= base:
        return f"✅ 中枢上沿以上（≥{base:.0f}%）"
    if promo >= base * 0.8:
        return f"⚠️ 略低于中枢（{base:.0f}%）"
    return f"❌ 明显偏低（中枢 {base:.0f}%）"


# ----------------------------------------------------------------------------
# 当日选股表现（读取 CNE 数据湖 screener_results 表：trade_date=asof 的选股结果及已回填的当日涨幅）
# ----------------------------------------------------------------------------
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STORE_DEFAULT = os.path.join(SCRIPT_DIR, "intraday_lake")


def load_screener_results(con, iso: str, store_dir: str | None = None):
    """读取数据湖 screener_results 表中 trade_date=iso 的当日选股结果；
    视图为空/不存在（可能被数据湖刷新重置）时回退直读 intraday_lake/screener_results/*.parquet。"""
    try:
        df = con.execute(
            "select * from screener_results where trade_date = CAST(? AS DATE)", [iso]
        ).fetchdf()
        if len(df):
            return df
    except Exception:  # noqa: BLE001
        pass
    d = os.path.join(store_dir or STORE_DEFAULT, "screener_results")
    if os.path.isdir(d) and any(f.endswith(".parquet") for f in os.listdir(d)):
        try:
            glob_p = os.path.join(d, "*.parquet").replace("\\", "/")
            df = con.execute(
                f"select * from read_parquet('{glob_p}', union_by_name = true) "
                "where trade_date = CAST(? AS DATE)", [iso]
            ).fetchdf()
            if len(df):
                return df
        except Exception:  # noqa: BLE001
            return None
    return None


def _status_text(v) -> str:
    if v is None:
        return "—"
    if not isinstance(v, str) and pd.isna(v):
        return "—"
    s = str(v).strip()
    return s if s and s.lower() != "nan" else "—"


def selection_performance(sel: pd.DataFrame, day: pd.DataFrame) -> dict:
    """把 screener_results 的当日选股名单与 asof 行情对齐，给出全部入选股当日涨跌与汇总统计。
    优先使用表中已回填的表现列（perf_close/open_pct/chg_pct/status）；为空的行用 day（daily_bars）兜底计算。"""
    dmap = day.drop_duplicates("symbol").set_index("symbol")
    has_perf_cols = "chg_pct" in sel.columns
    rows: list[dict] = []
    for _, r in sel.iterrows():
        sym = str(r["symbol"])
        base: dict = {"symbol": sym, "name": str(r.get("name") or sym), "missing": True}
        for c in ("energy_grade", "energy_score", "score"):
            if c in sel.columns and pd.notna(r[c]):
                base[c] = r[c]
        for c in ("hist7_count", "hist14_count"):
            if c in sel.columns and pd.notna(r[c]):
                base[c] = int(r[c])
        perf_ok = (has_perf_cols and pd.notna(r.get("chg_pct"))
                   and pd.notna(r.get("open_pct")) and pd.notna(r.get("perf_close")))
        if perf_ok:
            st = _status_text(r.get("status"))
            base.update({
                "missing": False,
                "open": float(r["perf_open"]) if pd.notna(r.get("perf_open")) else float("nan"),
                "close": float(r["perf_close"]),
                "open_pct": float(r["open_pct"]),
                "chg_pct": float(r["chg_pct"]),
                "status": st,
                "is_zt": st == "涨停",
                "is_dt": st == "跌停",
            })
        elif sym in dmap.index:
            q = dmap.loc[sym]
            pc = float(q["pc"])
            st = ("涨停" if bool(q["is_zt"]) else
                  "跌停" if bool(q["is_dt"]) else
                  "炸板" if bool(q["zhaban"]) else "—")
            base.update({
                "missing": False,
                "open": float(q["open"]),
                "close": float(q["close"]),
                "open_pct": (float(q["open"]) / pc - 1.0) * 100.0,
                "chg_pct": float(q["chg_pct"]),
                "status": st,
                "is_zt": bool(q["is_zt"]),
                "is_dt": bool(q["is_dt"]),
            })
        rows.append(base)
    per = pd.DataFrame(rows)
    stats: dict = {"n": len(per), "n_valid": 0, "n_missing": 0}
    valid = per[~per["missing"]] if len(per) else per
    stats["n_valid"] = len(valid)
    stats["n_missing"] = len(per) - len(valid)
    if len(valid):
        chg = valid["chg_pct"]
        stats.update({
            "up": int((chg > 0.005).sum()),
            "down": int((chg < -0.005).sum()),
            "flat": int((chg.abs() <= 0.005).sum()),
            "avg": float(chg.mean()),
            "median": float(chg.median()),
            "max": float(chg.max()), "max_name": valid.loc[chg.idxmax(), "name"],
            "min": float(chg.min()), "min_name": valid.loc[chg.idxmin(), "name"],
            "zt": int(valid["is_zt"].sum()), "dt": int(valid["is_dt"].sum()),
            "high_open": int((valid["open_pct"] > 0.005).sum()),
            "low_open": int((valid["open_pct"] < -0.005).sum()),
        })
    return {"rows": per, "stats": stats}


# ----------------------------------------------------------------------------
# 数据湖 market_sentiment_daily：每日市场情绪入库（parquet 快照 + 视图，每日多行）
#   - kind='open'  行：由 opening_sentiment.py 每次速报写一行（snapshot_time='HH:MM'，同日各时点都保留）
#   - kind='close' 行：由本脚本写（每日一行，snapshot_time='close'）
#   两方按 (kind, snapshot_time) 合并（upsert_sentiment_rows），互不覆盖。
# ----------------------------------------------------------------------------
SENTIMENT_OPEN_COLS = [
    "open_tone", "open_tone_desc", "open_prev_trade_date", "open_prev_zt_n",
    "open_prev_dt_n", "open_prev_max_lb", "open_prev_zt_open_mean",
    "open_prev_zt_high", "open_prev_zt_low", "open_prev_zt_flat",
    "open_prev_zt_high_ratio", "open_prev_zt_low_ratio", "open_prev_zt_yizi",
    "open_prev_zt_he", "open_prev_zt_now_mean", "open_prev_zt_red_ratio",
    "open_lb_n", "open_lb_open_mean", "open_mb_n", "open_mb_open_mean",
    "open_live_zt", "open_live_zb", "open_live_dt", "open_live_zhaban_rate",
    "open_live_max_board", "open_pool_ok", "open_plan_stage", "open_plan_outlook",
    "open_verdict", "open_sh_chg", "open_sz_chg", "open_cyb_chg",
]
SENTIMENT_CLOSE_COLS = [
    "amount_trillion", "zt_count", "dt_count", "zhaban_count", "zhaban_rate",
    "big_mian", "max_board", "lianban_count", "premium_pct", "premium_win_pct",
    "promotion_pct", "up_count", "down_count", "median_chg_pct", "score", "stage",
    "tail_available", "tail_zhaban_rate", "tail_reseal_rate",
]
SENTIMENT_TABLE_COLS = (["trade_date", "kind", "snapshot_time"]
                        + SENTIMENT_OPEN_COLS + SENTIMENT_CLOSE_COLS + ["created_at"])
# 统一 schema 类型（跨日/跨写方的 parquet 文件 union_by_name 类型一致）
SENTIMENT_TABLE_DTYPES = {
    "kind": "string", "snapshot_time": "string",
    "open_tone": "string", "open_tone_desc": "string", "open_prev_trade_date": "string",
    "open_plan_stage": "string", "open_plan_outlook": "string", "open_verdict": "string",
    "open_prev_zt_n": "Int64", "open_prev_dt_n": "Int64", "open_prev_max_lb": "Int64",
    "open_prev_zt_high": "Int64", "open_prev_zt_low": "Int64", "open_prev_zt_flat": "Int64",
    "open_prev_zt_yizi": "Int64", "open_prev_zt_he": "Int64",
    "open_lb_n": "Int64", "open_mb_n": "Int64", "open_live_zt": "Int64",
    "open_live_zb": "Int64", "open_live_dt": "Int64", "open_live_max_board": "Int64",
    "open_pool_ok": "boolean",
    "open_prev_zt_open_mean": "float64", "open_prev_zt_high_ratio": "float64",
    "open_prev_zt_low_ratio": "float64", "open_prev_zt_now_mean": "float64",
    "open_prev_zt_red_ratio": "float64", "open_lb_open_mean": "float64",
    "open_mb_open_mean": "float64", "open_live_zhaban_rate": "float64",
    "open_sh_chg": "float64", "open_sz_chg": "float64", "open_cyb_chg": "float64",
    "amount_trillion": "float64", "zt_count": "Int64", "dt_count": "Int64",
    "zhaban_count": "Int64", "zhaban_rate": "float64", "big_mian": "Int64",
    "max_board": "Int64", "lianban_count": "Int64", "premium_pct": "float64",
    "premium_win_pct": "float64", "promotion_pct": "float64", "up_count": "Int64",
    "down_count": "Int64", "median_chg_pct": "float64", "score": "float64",
    "stage": "string", "tail_available": "boolean",
    "tail_zhaban_rate": "float64", "tail_reseal_rate": "float64",
}


def upsert_sentiment_rows(rows: list[dict], store_dir: str, iso: str) -> str | None:
    """把若干行（每条须含 kind / snapshot_time）合并进数据湖 market_sentiment_daily 当日快照。

    读已有 intraday_lake/market_sentiment_daily/trade_date=<iso>.parquet（旧文件无 kind /
    snapshot_time 列 → 视作收盘行 'close'），按 (kind, snapshot_time) 去重（新行覆盖旧行，
    其它快照行/另一类行保留），补齐统一列并按 SENTIMENT_TABLE_DTYPES 转型后幂等写回。
    返回快照路径。
    """
    import fetch_intraday as fi
    iso = str(iso)[:10]
    path = os.path.join(store_dir, "market_sentiment_daily", f"trade_date={iso}.parquet")
    cur = pd.DataFrame()
    if os.path.exists(path):
        try:
            cur = pd.read_parquet(path)
        except Exception:  # noqa: BLE001
            cur = pd.DataFrame()
    if len(cur):
        if "kind" not in cur.columns:
            cur["kind"] = "close"
        else:
            cur["kind"] = cur["kind"].fillna("close")
        if "snapshot_time" not in cur.columns:
            cur["snapshot_time"] = "close"
        else:
            cur["snapshot_time"] = cur["snapshot_time"].fillna("close")

    new = pd.DataFrame(rows)
    new["trade_date"] = pd.to_datetime(iso).date()
    out = pd.concat([cur, new], ignore_index=True) if len(cur) else new
    out = out.drop_duplicates(subset=["kind", "snapshot_time"], keep="last")
    out = out.sort_values(["snapshot_time"]).reset_index(drop=True)
    out["trade_date"] = pd.to_datetime(out["trade_date"]).dt.date
    for c in SENTIMENT_TABLE_COLS:
        if c not in out.columns:
            out[c] = pd.NA
    out = out[SENTIMENT_TABLE_COLS]
    for c, dtp in SENTIMENT_TABLE_DTYPES.items():
        if c not in out.columns:
            continue
        try:
            # float64 不能直接 astype（全 NA 列为 pd.NA 对象会报错）→ 用 to_numeric 转 NaN
            if dtp == "float64":
                out[c] = pd.to_numeric(out[c], errors="coerce").astype("float64")
            else:
                out[c] = out[c].astype(dtp)
        except Exception:  # noqa: BLE001
            pass
    return fi.save_table_snapshot(out, store_dir, "market_sentiment_daily", iso)


def write_sentiment_daily(con, panel: pd.DataFrame, asof: str, db_path: str,
                          store_dir: str) -> str | None:
    """把 asof 当日的收盘情绪面板行写入数据湖 market_sentiment_daily（kind='close' 行）。

    与开盘情绪（opening_sentiment.py 写 kind='open' 行）同表，按 (kind, snapshot_time)
    合并，互不覆盖。注册视图需要读写连接 → 会先关闭传入的只读 con（之后不再使用）。
    返回快照路径（无数据/失败返回 None）。
    """
    asof_str = str(asof)[:10]
    row = panel[panel["date"].astype(str).str[:10] == asof_str]
    if row.empty:
        print(f"market_sentiment_daily：情绪面板无 {asof_str} 行，未写入")
        return None
    r0 = row.iloc[0]
    rec: dict = {"kind": "close", "snapshot_time": "close"}
    for c in SENTIMENT_CLOSE_COLS:
        rec[c] = r0.get(c)
    rec["created_at"] = pd.Timestamp.now(tz="Asia/Shanghai")

    import fetch_intraday as fi
    try:
        path = upsert_sentiment_rows([rec], store_dir, asof_str)
        print(f"收盘情绪已写入数据湖 market_sentiment_daily（trade_date={asof_str}，kind=close，"
              f"阶段={r0.get('stage')}，温度={r0.get('score')}）：{path}")
    except Exception as exc:  # noqa: BLE001
        print(f"写入 market_sentiment_daily 快照失败（忽略）：{exc!r}")
        return None
    try:
        con.close()
    except Exception:  # noqa: BLE001
        pass
    try:
        con_rw = duckdb.connect(db_path)
        try:
            fi.ensure_lake_views(con_rw, store_dir, tables=("market_sentiment_daily",))
        finally:
            con_rw.close()
    except Exception as exc:  # noqa: BLE001
        print(f"market_sentiment_daily 视图注册失败（parquet 已保存，下次 fetch_intraday 会重试注册）：{exc!r}")
    return path


# ----------------------------------------------------------------------------
# 报告
# ----------------------------------------------------------------------------
def build_report(asof: str, m: dict, prev_m: dict | None, metrics_hist: list[dict],
                 score: float, stage: str, reasons: list[str], prev_stage: str | None,
                 base_promo: float, base_zt: float, df: pd.DataFrame,
                 selection_perf: dict | None = None) -> str:
    plan = next_day_plan(stage)
    L: list[str] = []
    L.append(f"# A股短线情绪日报 · {asof}")
    L.append("")
    L.append("## 一、核心结论")
    L.append("")
    prev_txt = f"（昨日：{prev_stage}）" if prev_stage else ""
    L.append(f"- **情绪周期阶段：{stage}** {prev_txt}")
    L.append(f"- **情绪温度分：{score:.0f} / 100**")
    L.append(f"- **次日预判：{plan['outlook']}**")
    L.append(f"- **判定依据：** " + "；".join(reasons))
    L.append("")

    L.append("## 二、广发证券短线情绪指标仪表盘")
    L.append("")
    L.append("| 维度 | 观察指标 | 今日 | 昨日 | 活跃/可操作阈值 | 周期信号 | 判定 |")
    L.append("|---|---|---:|---:|---|---|---|")
    # rows
    def v(x, f="{}"):
        return "—" if x is None or (isinstance(x, float) and pd.isna(x)) else f.format(x)
    def amt_txt(x):
        return "—" if x is None or pd.isna(x) else f"{x:.2f} 万亿"
    pm = prev_m or {}
    L.append(f"| 指数氛围 | 成交额 | {amt_txt(m['amount'])} | {amt_txt(pm.get('amount'))} | 1.2–1.5 万亿以上 | 持续萎缩→防守 | {status_amt(m['amount'])} |")
    L.append(f"| 短线情绪 | 涨停家数 | {m['zt_count']} 家 | {v(pm.get('zt_count'), '{:.0f}')} 家 | 60–90 家以上 | 明显低于区间→防御 | {status_zt(m['zt_count'])} |")
    L.append(f"| 短线情绪 | 连板高度 | {m['max_board']} 板 | {v(pm.get('max_board'), '{:.0f}')} 板 | 5–7 板或以上 | 压制在 3 板以下→防守 | {status_height(m['max_board'])} |")
    L.append(f"| 短线情绪 | 跌停家数 | {m['dt_count']} 家 | {v(pm.get('dt_count'), '{:.0f}')} 家 | 10 家以内 | 跌停扩散→防守 | {status_dt(m['dt_count'])} |")
    L.append(f"| 赚钱效应（赔率） | 昨日涨停今日平均涨幅（近似连板指数） | {v(m.get('premium'), '{:+.2f}%')} | {v(pm.get('premium'), '{:+.2f}%')} | 连板指数 3–5% 或以上 | 低于区间/多数断板→防守 | {status_premium(m.get('premium'))} |")
    L.append(f"| 赚钱效应（胜率） | 晋级率（昨日涨停→今日晋级） | {v(m.get('promotion'), '{:.1f}%')} | {v(pm.get('promotion'), '{:.1f}%')} | 近期中枢上沿以上（中枢 {base_promo:.1f}%） | 普遍偏低/结构恶化 | {status_promo(m.get('promotion'), base_promo)} |")
    L.append("")

    L.append("## 三、全日数据汇总")
    L.append("")
    L.append(f"- **涨停 {m['zt_count']} 家 / 跌停 {m['dt_count']} 家**；触及涨停 {m['touched_count']} 家，炸板 {m['zhaban_count']} 家，"
             f"**炸板率 {m['zhaban_rate']:.1f}%**；**大面股 {m['big_mian']} 家**（高点→收盘回撤≥10%）")
    L.append(f"- **连板数（≥2板）{m['lianban_count']} 家**，最高 **{m['max_board']} 板**；梯队分布："
             + ("、".join(f"{k}板 {v_}家" for k, v_ in sorted(m["ladder"].items(), reverse=True)) or "无"))
    L.append(f"- 昨日涨停股今日平均涨幅 **{v(m.get('premium'), '{:+.2f}%')}**（中位 {v(m.get('premium_median'), '{:+.2f}%')} / 胜率 {m.get('premium_win', float('nan')):.0f}%）；"
             + ("昨日连板股（≥2板）今日平均涨幅 " + v(m.get("lb_premium"), "{:+.2f}%") if not pd.isna(m.get("lb_premium")) else "昨日连板股今日表现：—"))
    amt_line = f"- 成交额 **{amt_txt(m['amount'])}**（昨日 {amt_txt(pm.get('amount'))}"
    if not pd.isna(m["amount"]) and not pd.isna(pm.get("amount", float("nan"))):
        amt_line += f"，环比 {(m['amount']/pm['amount']-1)*100:+.1f}%"
    amt_line += "）"
    L.append(amt_line)
    L.append(f"- 全市场涨跌家数：上涨 {m['up_count']} / 下跌 {m['down_count']}（中位涨跌幅 {m['median_chg']:+.2f}%）")
    L.append("")

    # 晋级率梯队
    L.append("**晋级率梯队（昨日 N 板 → 今日 N+1 板）**")
    L.append("")
    if m.get("tiers"):
        L.append("| 梯队 | 昨日家数 | 今日晋级 | 晋级率 |")
        L.append("|---|---:|---:|---:|")
        for k, t in sorted(m["tiers"].items()):
            L.append(f"| {k}进{k+1} | {t['total']} | {t['promoted']} | {t['rate']:.1f}% |")
    else:
        L.append("（无昨日连板数据）")
    L.append("")
    if m.get("top_boards"):
        L.append("**今日高标**：" + "、".join(f"{n}（{s}）{b}板" for s, n, b in m["top_boards"]))
        L.append("")

    L.append("## 四、情绪周期阶段判断")
    L.append("")
    L.append(f"- 规则判定结果：**{stage}**" + (f"（昨日判定：{prev_stage}）" if prev_stage else ""))
    L.append("- 触发依据：" + "；".join(reasons))
    L.append(f"- 参考：近期 10 日涨停均值 {base_zt:.0f} 家、晋级率中枢 {base_promo:.1f}%、情绪温度 {score:.0f}/100")
    L.append("")

    L.append("## 五、尾盘信号")
    L.append("")
    tail = m.get("tail")
    if tail and tail.get("available"):
        L.append(f"> 数据源：minute_bars 1m（{tail['n_symbols']} 只，源 {'/'.join(tail['sources']) or '—'}）"
                 + ("、limit_events（封板资金/首封时间/开板次数）" if tail.get("has_limit_events")
                    else "；limit_events 当日无数据"))
        L.append("")
        rr = "—" if pd.isna(tail["tail_reseal_rate"]) else f"{tail['tail_reseal_rate']:.1f}%"
        L.append(f"- 14:30 封板 **{tail['sealed_1430']}** 家 → 收盘封板 {tail['close_sealed']} 家；"
                 f"**尾盘炸板 {tail['tail_zhaban']} 家**（回封 {tail['tail_resealed']} / 未回封 {tail['tail_failed']}），"
                 f"尾盘回封率 {rr}；尾盘触板回落 {tail['tail_touch_fail']} 家")
        L.append(f"- **尾盘炸板率 {tail['tail_zhaban_rate']:.1f}%**（尾盘炸板 ÷ 当日曾涨停 {tail['denom']} 家："
                 f"涨停 {tail['zt_den']} + 炸板 {tail['zb_den']}）")
        if tail.get("top_fate"):
            parts = []
            for ft in tail["top_fate"]:
                tr = "" if pd.isna(ft["tail_ret_pct"]) else f"，14:30 后 {ft['tail_ret_pct']:+.1f}%"
                rt = "—" if pd.isna(ft["ret_pct"]) else f"{ft['ret_pct']:+.1f}%"
                parts.append(f"{ft['name']} {ft['fate']}（{rt}{tr}）")
            hdr = (f"昨日最高板（{prev_m['max_board']} 板）今日去向：" if prev_m
                   else "昨日最高板今日去向：")
            L.append("- " + hdr + "；".join(parts))
        if tail.get("seal_detail"):
            L.append("")
            L.append("**封板资金 / 封板质量 Top（limit_events.seal_amount）**")
            L.append("")
            L.append("| 代码 | 名称 | 连板 | 封板资金(亿) | 首封时间 | 末封时间 | 开板次数 | 14:30后封板占比 |")
            L.append("|---|---|---:|---:|---|---|---:|---:|")
            for d0 in tail["seal_detail"][:8]:
                sy = "—" if pd.isna(d0["seal_yi"]) else f"{d0['seal_yi']:.2f}"
                sr = ("—" if (d0["tail_seal_ratio"] is None or pd.isna(d0["tail_seal_ratio"]))
                      else f"{d0['tail_seal_ratio']:.0f}%")
                oc = "—" if d0["open_count"] is None else str(d0["open_count"])
                L.append(f"| {d0['symbol']} | {d0['name']} | {d0['streak']} | {sy} | "
                         f"{d0['first_limit_time'] or '—'} | {d0['last_limit_time'] or '—'} | {oc} | {sr} |")
            L.append("")
        notes = []
        if tail["tail_zhaban_rate"] >= 20 or tail["tail_failed"] >= 1:
            notes.append(f"尾盘炸板率 {tail['tail_zhaban_rate']:.1f}%、未回封 {tail['tail_failed']} 家"
                         " → 封板质量转差，次日防分歧")
        if ((not pd.isna(tail["tail_reseal_rate"])) and tail["tail_reseal_rate"] >= 50
                and tail["tail_zhaban"] >= 2):
            notes.append(f"尾盘炸板回封率 {tail['tail_reseal_rate']:.0f}% → 尾盘承接较强，次日偏修复")
        L.append("- 尾盘信号解读：" + ("；".join(notes) if notes else "尾盘未见明显异常，封板质量正常"))
        L.append("")
    else:
        L.append("> 数据说明：minute_bars 当日无分钟数据，尾盘分时未启用；以下用日线可用代理指标观察。")
        L.append("")
        if prev_m:
            zbr_chg = m["zhaban_rate"] - prev_m.get("zhaban_rate", 0.0)
            L.append(f"- 炸板率：{prev_m.get('zhaban_rate', float('nan')):.1f}% → **{m['zhaban_rate']:.1f}%**（{zbr_chg:+.1f}pct）"
                     + ("，封板质量明显转差（尾盘抛压/炸板飙升信号）" if zbr_chg >= 10 else ""))
        L.append(f"- 大面股：{m['big_mian']} 家（≥10% 回撤）；跌停：{m['dt_count']} 家")
        # 高标表现：昨日最高板今日结果
        if prev_m and prev_m.get("top_boards"):
            prev_max = prev_m["max_board"]
            prev_high = [s for s, n, b in prev_m["top_boards"] if b == prev_max]
            day = df[df["trade_date"] == pd.Timestamp(m["date"])]
            dmap = day.set_index("symbol")
            parts = []
            for s in prev_high[:5]:
                nm = next((n for ss_, n, b in prev_m["top_boards"] if ss_ == s), s)
                if s in dmap.index:
                    row = dmap.loc[s]
                    if bool(row["is_zt"]):
                        st = f"继续封板（{int(row['streak'])}板）"
                    elif bool(row["zhaban"]):
                        st = f"炸板未回封（{row['chg_pct']:+.1f}%）"
                    else:
                        st = f"断板（{row['chg_pct']:+.1f}%）"
                    parts.append(f"{nm} {st}")
            if parts:
                L.append(f"- 昨日最高板（{prev_max} 板）今日去向：" + "；".join(parts))
        L.append("- 资金风格：数据湖暂无板块资金流（分时口径）数据，请结合板块涨跌幅与成交额榜辅助判断资金是回流主线还是转向防御。")
        L.append("")

    L.append("## 六、当日选股表现")
    L.append("")
    if selection_perf and selection_perf.get("rows") is not None and len(selection_perf["rows"]):
        sp = selection_perf
        st = sp["stats"]
        per = sp["rows"]
        sel_date_txt = sp.get("sel_date")
        L.append(f"> 选股来源：CNE 数据湖 screener_results（trade_date {asof}"
                 + (f"，选股数据日 {sel_date_txt}" if sel_date_txt else "")
                 + f"，共 {st['n']} 只）")
        L.append("")

        def _f(r, c, fmt="{}"):
            v = r.get(c)
            return "—" if v is None or pd.isna(v) else fmt.format(v)

        if st["n_valid"]:
            up_pct = st["up"] / st["n_valid"] * 100
            L.append(f"- **今日涨跌：上涨 {st['up']} 家 / 下跌 {st['down']} 家 / 平盘 {st['flat']} 家**"
                     f"（上涨占比 {up_pct:.1f}%）；**平均涨跌幅 {st['avg']:+.2f}%**（中位 {st['median']:+.2f}%）；"
                     f"涨停 {st['zt']} 家、跌停 {st['dt']} 家")
            L.append(f"- 最强 **{st['max_name']} {st['max']:+.2f}%**；最弱 **{st['min_name']} {st['min']:+.2f}%**；"
                     f"高开 {st['high_open']} 家 / 低开 {st['low_open']} 家")
            all_med = m.get("median_chg", float("nan"))
            if not pd.isna(all_med):
                L.append(f"- 对比全市场：选股中位涨跌幅 {st['median']:+.2f}% vs 全市场中位涨跌幅 {all_med:+.2f}%"
                         f"（超额 {st['median'] - all_med:+.2f} pct）")
            if st["n_missing"]:
                L.append(f"- 其中 {st['n_missing']} 只今日停牌/无行情，未计入统计")
            L.append("")
        else:
            L.append("- 全部入选股今日停牌/无行情，无法统计")
            L.append("")
        has_energy = "energy_grade" in per.columns and per["energy_grade"].notna().any()
        if has_energy:
            L.append("| 代码 | 名称 | 近7日入选 | 近14日入选 | 能量评级 | 能量分 | 今开涨幅 | 今日涨跌幅 | 收盘 | 状态 |")
            L.append("|---|---|---:|---:|---|---:|---:|---:|---:|---|")
        else:
            L.append("| 代码 | 名称 | 近7日入选 | 近14日入选 | 综合评分 | 今开涨幅 | 今日涨跌幅 | 收盘 | 状态 |")
            L.append("|---|---|---:|---:|---:|---:|---:|---:|---|")
        for _, r in per.iterrows():
            h7 = _f(r, "hist7_count", "{:.0f}")
            h14 = _f(r, "hist14_count", "{:.0f}")
            if r["missing"]:
                if has_energy:
                    L.append(f"| {r['symbol']} | {r['name']} | {h7} | {h14} | {_f(r, 'energy_grade')} | "
                             f"{_f(r, 'energy_score', '{:.1f}')} | — | — | — | 停牌/无数据 |")
                else:
                    L.append(f"| {r['symbol']} | {r['name']} | {h7} | {h14} | {_f(r, 'score', '{:.1f}')} | — | — | — | 停牌/无数据 |")
                continue
            if has_energy:
                L.append(f"| {r['symbol']} | {r['name']} | {h7} | {h14} | {_f(r, 'energy_grade')} | "
                         f"{_f(r, 'energy_score', '{:.1f}')} | {r['open_pct']:+.2f}% | {r['chg_pct']:+.2f}% | "
                         f"{r['close']:.2f} | {r['status']} |")
            else:
                L.append(f"| {r['symbol']} | {r['name']} | {h7} | {h14} | {_f(r, 'score', '{:.1f}')} | "
                         f"{r['open_pct']:+.2f}% | {r['chg_pct']:+.2f}% | {r['close']:.2f} | {r['status']} |")
        L.append("")
    else:
        L.append(f"> CNE 数据湖 screener_results 无 {asof} 选股结果（或未入库），本项跳过。")
        L.append("")

    L.append("## 七、次日预案")
    L.append("")
    L.append(f"- **预判**：{plan['outlook']}")
    L.append(f"- **观察重点**：{plan['watch']}")
    L.append(f"- **操作策略**：{plan['action']}")
    L.append("")

    L.append("## 八、近 10 日情绪面板")
    L.append("")
    L.append("| 日期 | 成交额(万亿) | 涨停 | 跌停 | 炸板率 | 最高板 | 连板数 | 昨涨停溢价 | 晋级率 | 大面股 | 温度分 | 阶段 |")
    L.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for h in metrics_hist[-10:]:
        amt_h = "—" if pd.isna(h["amount"]) else f"{h['amount']:.2f}"
        L.append(f"| {h['date']} | {amt_h} | {h['zt_count']} | {h['dt_count']} | {h['zhaban_rate']:.1f}% | "
                 f"{h['max_board']} | {h['lianban_count']} | {h['premium']:+.2f}% | {h['promotion']:.1f}% | "
                 f"{h['big_mian']} | {h['score']:.0f} | {h['stage']} |")
    L.append("")
    L.append("## 附：指标口径说明")
    L.append("")
    L.append("- 涨停/跌停：按板块涨跌幅限制（主板 10%、创业板/科创板 20%、北交所 30%、主板 ST 5%）计算涨跌停价并四舍五入到分，收盘价触及即判定；上市 10 个自然日内的新股不计入。")
    L.append("- 炸板：日内最高价触及涨停价但收盘未封板；炸板率 = 炸板数 /（涨停数 + 炸板数）。")
    L.append("- 连板：连续涨停天数；连板高度 = 当日涨停股中最大连续涨停天数。")
    L.append("- 昨日涨停今日平均涨幅（溢价）：昨日涨停股今日涨跌幅的均值（接近“连板指数”涨幅口径）。")
    L.append("- 晋级率：昨日涨停股中今日再度涨停的比例；梯队晋级率按昨日连板数分组计算。")
    L.append("- 大面股：日内最高价到收盘回撤 ≥10% 的非涨停个股数量。")
    L.append("- 情绪温度分（0–100）：成交额 15% + 涨停数 20% + 连板高度 15% + 跌停（反向）15% + 昨日涨停溢价 20% + 晋级率（相对中枢）15%，并对高炸板率/多大面做风险扣分。")
    L.append("- 本报告基于收盘后日线数据的规则化判定，仅供研究参考，不构成投资建议。")
    L.append("")
    return "\n".join(L)


# ----------------------------------------------------------------------------
# 邮件（复用 stock_screener 的 .mail.env 配置：SCREENER_SMTP_USER/PASS/HOST/PORT、SCREENER_MAIL_TO）
# ----------------------------------------------------------------------------
def load_mail_env(path: str | None = None) -> dict[str, str]:
    cfg: dict[str, str] = {}
    if not path:
        default = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".mail.env")
        path = default if os.path.exists(default) else None
    if not path:
        return cfg
    if not os.path.exists(path):
        raise SystemExit(f"找不到邮件配置文件：{path}")
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.strip().strip('"').strip("'")
    return cfg


def _pick(cli_value, key: str, cfg: dict[str, str], default: str = "") -> str:
    if cli_value not in (None, ""):
        return str(cli_value)
    return os.environ.get(key) or cfg.get(key) or default


def _md_inline(s: str) -> str:
    s = escape(s)
    s = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", s)
    s = re.sub(r"`(.+?)`", r"<code>\1</code>", s)
    return s


def md_to_html(md: str) -> str:
    """把本脚本生成的 Markdown 报告转成简洁 HTML 邮件正文。"""
    lines = md.splitlines()
    out: list[str] = []
    in_ul = False
    i = 0

    def close_ul():
        nonlocal in_ul
        if in_ul:
            out.append("</ul>")
            in_ul = False

    while i < len(lines):
        line = lines[i].rstrip()
        if line.strip().startswith("|"):
            close_ul()
            block = []
            while i < len(lines) and lines[i].strip().startswith("|"):
                block.append(lines[i].strip())
                i += 1
            rows = [[c.strip() for c in r.strip("|").split("|")] for r in block]
            rows = [r for r in rows if not all(set(c) <= set("-: ") and c for c in r)]
            if rows:
                out.append('<table style="border-collapse:collapse;font-size:13px;margin:8px 0">')
                out.append("<tr>" + "".join(
                    '<th style="padding:5px 8px;text-align:left;background:#f3f4f6;border-bottom:1px solid #d1d5db;white-space:nowrap">'
                    f"{_md_inline(c)}</th>" for c in rows[0]) + "</tr>")
                for r in rows[1:]:
                    out.append("<tr>" + "".join(
                        '<td style="padding:5px 8px;border-bottom:1px solid #e5e7eb;white-space:nowrap">'
                        f"{_md_inline(c)}</td>" for c in r) + "</tr>")
                out.append("</table>")
            continue
        if line.startswith("## "):
            close_ul()
            out.append(f'<h3 style="margin:14px 0 6px;font-size:16px">{_md_inline(line[3:])}</h3>')
        elif line.startswith("# "):
            close_ul()
            out.append(f'<h2 style="margin:0 0 8px;font-size:20px">{_md_inline(line[2:])}</h2>')
        elif line.startswith("> "):
            close_ul()
            out.append('<div style="margin:6px 0;padding:6px 10px;border-left:3px solid #9ca3af;'
                       f'background:#f9fafb;color:#4b5563;font-size:12px">{_md_inline(line[2:])}</div>')
        elif line.startswith("- "):
            if not in_ul:
                out.append('<ul style="margin:4px 0 8px 18px;padding:0">')
                in_ul = True
            out.append(f"<li style=\"margin:3px 0\">{_md_inline(line[2:])}</li>")
        else:
            close_ul()
            if line.strip():
                out.append(f'<p style="margin:6px 0">{_md_inline(line)}</p>')
        i += 1
    close_ul()
    return ('<!doctype html><html><body style="margin:0;padding:16px;'
            "font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Arial,sans-serif;"
            'color:#111827">' + "\n".join(out) + "</body></html>")


def build_sentiment_email(asof: str, report_md: str, md_path: str, csv_path: str,
                          stage: str, score: float, sender: str,
                          recipients: list[str], subject_prefix: str = "") -> EmailMessage:
    msg = EmailMessage()
    msg["Subject"] = f"{subject_prefix}大盘情绪日报 {asof}：{stage}（温度 {score:.0f}）"
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)
    msg.set_content(report_md)
    msg.add_alternative(md_to_html(report_md), subtype="html")
    for path, subtype in ((md_path, "plain"), (csv_path, "csv")):
        if path and os.path.exists(path):
            with open(path, "rb") as f:
                msg.add_attachment(f.read(), maintype="text", subtype=subtype,
                                   filename=os.path.basename(path))
    return msg


def send_email_smtp(msg: EmailMessage, host: str, port: int, user: str, password: str) -> None:
    context = ssl.create_default_context()
    with smtplib.SMTP_SSL(host, port, timeout=30, context=context) as server:
        server.login(user, password)
        server.send_message(msg)


def handle_email(args, asof: str, report_md: str, md_path: str, csv_path: str,
                 stage: str, score: float) -> int:
    """按 .mail.env（或环境变量）发送情绪日报；未配置凭据时提示但不报错。"""
    cfg = load_mail_env(args.mail_env)
    smtp_user = _pick(args.smtp_user, "SCREENER_SMTP_USER", cfg)
    smtp_pass = os.environ.get("SCREENER_SMTP_PASS") or cfg.get("SCREENER_SMTP_PASS", "")
    smtp_host = _pick(args.smtp_host, "SCREENER_SMTP_HOST", cfg, "smtp.163.com")
    try:
        smtp_port = int(_pick(args.smtp_port, "SCREENER_SMTP_PORT", cfg, "465"))
    except (TypeError, ValueError):
        smtp_port = 465
    to_raw = _pick(args.to, "SCREENER_MAIL_TO", cfg) or smtp_user
    recipients = [a.strip() for a in to_raw.replace(";", ",").split(",") if a.strip()]
    subject_prefix = args.subject or ""
    configured = bool(smtp_user and smtp_pass)

    if args.email_preview:
        sender = formataddr(("情绪日报助手", smtp_user or "screener@163.com"))
        msg = build_sentiment_email(asof, report_md, md_path, csv_path, stage, score,
                                    sender, recipients or ["me@example.com"], subject_prefix)
        eml_path = os.path.join(args.outdir, f"情绪日报预览_{asof}.eml")
        with open(eml_path, "wb") as f:
            f.write(msg.as_bytes())
        print(f"已生成邮件预览（未发送）：{eml_path}")
        return 0

    if not configured:
        if args.email:
            print("邮件发送失败：未配置 SCREENER_SMTP_USER / SCREENER_SMTP_PASS"
                  "（163 邮箱请使用「客户端授权码」，不是登录密码）。", file=sys.stderr)
            return 2
        print("提示：未配置邮箱凭据（SCREENER_SMTP_USER / SCREENER_SMTP_PASS），本次不发送邮件。")
        return 0

    msg = build_sentiment_email(asof, report_md, md_path, csv_path, stage, score,
                                formataddr(("情绪日报助手", smtp_user)),
                                recipients, subject_prefix)
    try:
        send_email_smtp(msg, smtp_host, smtp_port, smtp_user, smtp_pass)
    except Exception as exc:  # noqa: BLE001
        print(f"邮件发送失败：{exc}", file=sys.stderr)
        return 1
    print(f"邮件已发送至：{', '.join(recipients)}（SMTP {smtp_host}:{smtp_port}）")
    return 0


# ----------------------------------------------------------------------------
def main() -> int:
    ap = argparse.ArgumentParser(description="A股短线情绪日报（广发证券短线情绪指标体系）")
    ap.add_argument("--db", default=DB_DEFAULT, help="CNEquity duckdb 路径")
    ap.add_argument("--asof", default=None, help="YYYY-MM-DD；默认数据湖最新交易日")
    ap.add_argument("--days", type=int, default=45, help="加载多少个交易日用于连板/基线计算")
    ap.add_argument("--outdir", default=".", help="输出目录")
    ap.add_argument("--store-dir", default=STORE_DEFAULT,
                    help="数据湖 parquet 存储目录（默认脚本目录 intraday_lake；market_sentiment_daily 快照写入其中）")
    ap.add_argument("--email", action="store_true",
                    help="强制发送邮件；未配置凭据时报错（默认：.mail.env 已配置凭据时自动发送）")
    ap.add_argument("--no-email", action="store_true", help="不发送邮件")
    ap.add_argument("--email-preview", action="store_true", help="只生成 .eml 预览，不发信")
    ap.add_argument("--to", default=None, help="收件人，逗号分隔；默认 SCREENER_MAIL_TO 或发件人自己")
    ap.add_argument("--subject", default=None, help="邮件主题前缀")
    ap.add_argument("--smtp-host", default=None, help="SMTP 服务器，默认 smtp.163.com")
    ap.add_argument("--smtp-port", type=int, default=None, help="SMTP 端口，默认 465（SSL）")
    ap.add_argument("--smtp-user", default=None, help="发件 163 账号；默认 SCREENER_SMTP_USER")
    ap.add_argument("--mail-env", default=None,
                    help="KEY=VALUE 配置文件；默认查找脚本目录下 .mail.env（与选股脚本共用）")
    ap.add_argument("--intraday", choices=["auto", "on", "off"], default="auto",
                    help="尾盘分时信号：auto=当日 minute_bars 有数据就启用，否则退回日线代理（默认）；on/off 强制")
    ap.add_argument("--tail-start", default="14:30", help="尾盘分时窗口起点 HH:MM（默认 14:30）")
    args = ap.parse_args()

    con = duckdb.connect(args.db, read_only=True)
    # 法定节假日/非交易日跳过（与开盘情绪速报一致）：未显式指定 --asof 时检查"今天"
    if not args.asof:
        try:
            _today = pd.Timestamp.now().strftime("%Y-%m-%d")
            _row = con.execute(
                "select is_trading from trading_calendar where trade_date = CAST(? AS DATE)", [_today]
            ).fetchone()
            if _row is not None and not bool(_row[0]):
                print(f"{_today} 非交易日（休市），跳过情绪日报生成与发信")
                con.close()
                return 0
        except Exception:  # noqa: BLE001
            pass
    latest = args.asof or str(con.execute("select max(trade_date) from daily_bars").fetchone()[0])
    print(f"db={args.db}\nasof={latest}")
    today_str = pd.Timestamp.now().strftime("%Y-%m-%d")
    if str(latest) < today_str:
        print(f"提示：数据湖最新交易日 {latest} 早于今天 {today_str}（当日数据可能尚未入库），本报告基于 {latest} 数据")
    df = load_and_annotate(con, latest, args.days)
    dates = sorted(df["trade_date"].unique())
    if not dates:
        print("无数据")
        return 1
    latest_ts = pd.Timestamp(dates[-1])
    if latest_ts != pd.Timestamp(latest):
        print(f"警告：数据湖最新日为 {latest_ts.date()}，按 {latest_ts.date()} 统计")

    day_by_date = {d: g for d, g in df.groupby("trade_date")}
    # 逐日指标
    metrics_all: list[dict] = []
    for i, d in enumerate(dates):
        prev = day_by_date[dates[i - 1]] if i > 0 else None
        metrics_all.append(day_metrics(day_by_date[d], prev))
    hist = metrics_all[-15:]
    today = metrics_all[-1]
    prev_m = metrics_all[-2] if len(metrics_all) >= 2 else None

    # 基线：截止昨日的近 10 日（或更少）均值
    base_src = [x for x in metrics_all[-11:-1] if x is not None]
    promos = [x["promotion"] for x in base_src if not pd.isna(x["promotion"])]
    base_promo = float(np.mean(promos)) if promos else 30.0
    base_zt = float(np.mean([x["zt_count"] for x in base_src])) if base_src else 0.0

    # 逐日评分与阶段（从最近 10 日算起）
    prev_stage = None
    for idx in range(max(1, len(metrics_all) - 12), len(metrics_all)):
        mm = metrics_all[idx]
        pm = metrics_all[idx - 1] if idx > 0 else None
        # 该日基线用更早的数据（简化：用同样的 base 或滚动均值）
        b = [x["promotion"] for x in metrics_all[max(0, idx - 10):idx] if not pd.isna(x["promotion"])]
        b_promo = float(np.mean(b)) if b else base_promo
        sc = score_sentiment(mm, b_promo)
        st, _ = classify_stage(mm, pm, sc, b_promo)
        mm["score"], mm["stage"] = sc, st
        if idx == len(metrics_all) - 2:
            prev_stage = st
    # 最新日再按整段基线重算一次，保证一致
    score = score_sentiment(today, base_promo)
    stage, reasons = classify_stage(today, prev_m, score, base_promo)
    today["score"], today["stage"] = score, stage

    # 尾盘分时信号（可选）：优先 minute_bars 1m + limit_events；无数据自动退回日线代理
    tail = None
    if args.intraday != "off":
        try:
            tail = compute_tail_signals(con, str(latest_ts.date()),
                                        day_by_date[latest_ts], prev_m, args.tail_start)
        except Exception as exc:  # noqa: BLE001
            print(f"尾盘分时信号计算失败（退回日线代理）：{exc!r}")
            tail = None
        if tail:
            print(f"尾盘分时信号：14:30封板 {tail['sealed_1430']} 家 → 尾盘炸板 {tail['tail_zhaban']} 家"
                  f"（回封 {tail['tail_resealed']} / 未回封 {tail['tail_failed']}），"
                  f"尾盘炸板率 {tail['tail_zhaban_rate']:.1f}%，封板资金明细 {len(tail['seal_detail'])} 条")
        elif args.intraday == "on":
            print(f"警告：--intraday on 但 {latest} 无 minute_bars 数据，尾盘信号退回日线代理")
    today["tail"] = tail

    for h in hist:
        h.setdefault("score", score_sentiment(h, base_promo))
        if "stage" not in h:
            # 简化：用温度分给个粗分（近 10 日面板主要看数值）
            h["stage"] = "-"
    # 用逐日计算后的 stage 覆盖 hist 中已有的
    hist_by_date = {x["date"]: x for x in hist}
    for mm in metrics_all[-15:]:
        if mm["date"] in hist_by_date and "stage" in mm:
            hist_by_date[mm["date"]]["stage"] = mm["stage"]

    # 当日选股表现：读取 CNE 数据湖 screener_results（trade_date=当日）：名单由 07:00 stock_screener 写入，
    # 当日涨幅由 21:00 fetch_intraday 回填；未回填的行用当日 daily_bars 兜底计算
    selection_perf = None
    try:
        sel = load_screener_results(con, str(latest_ts.date()))
        if sel is not None and len(sel):
            selection_perf = selection_performance(sel, day_by_date[latest_ts])
            if "sel_date" in sel.columns and pd.notna(sel["sel_date"].iloc[0]):
                selection_perf["sel_date"] = str(pd.to_datetime(sel["sel_date"].iloc[0]).date())
            _st = selection_perf["stats"]
            print(f"当日选股表现：screener_results[trade_date={latest_ts.date()}] 共 {_st['n']} 只，"
                  + (f"上涨 {_st['up']} / 下跌 {_st['down']} / 平盘 {_st['flat']}，平均 {_st['avg']:+.2f}%"
                     if _st["n_valid"] else "今日无有效行情"))
        else:
            print(f"当日选股表现：screener_results 无 {latest_ts.date()} 选股结果（或未入库），本项跳过")
    except Exception as exc:  # noqa: BLE001
        print(f"当日选股表现读取失败（跳过本项）：{exc!r}")
        selection_perf = None

    report = build_report(latest, today, prev_m, hist, score, stage, reasons,
                          prev_stage, base_promo, base_zt, df, selection_perf=selection_perf)
    os.makedirs(args.outdir, exist_ok=True)
    md_path = os.path.join(args.outdir, f"情绪日报_{latest}.md")
    with open(md_path, "w", encoding="utf-8") as f:
        f.write(report)
    panel = pd.DataFrame([{
        "date": x["date"],
        "amount_trillion": round(x["amount"], 3) if not pd.isna(x["amount"]) else np.nan,
        "zt_count": x["zt_count"], "dt_count": x["dt_count"],
        "zhaban_count": x["zhaban_count"], "zhaban_rate": x["zhaban_rate"],
        "big_mian": x["big_mian"], "max_board": x["max_board"],
        "lianban_count": x["lianban_count"], "premium_pct": round(x["premium"], 2) if not pd.isna(x["premium"]) else np.nan,
        "premium_win_pct": round(x["premium_win"], 1) if not pd.isna(x["premium_win"]) else np.nan,
        "promotion_pct": round(x["promotion"], 1) if not pd.isna(x["promotion"]) else np.nan,
        "up_count": x["up_count"], "down_count": x["down_count"],
        "median_chg_pct": round(x["median_chg"], 2),
        "score": round(x.get("score", np.nan), 1), "stage": x.get("stage", ""),
        "tail_available": bool(x.get("tail")),
        "tail_zhaban_rate": (round(x["tail"]["tail_zhaban_rate"], 1)
                             if x.get("tail") else np.nan),
        "tail_reseal_rate": (round(x["tail"]["tail_reseal_rate"], 1)
                             if (x.get("tail") and not pd.isna(x["tail"]["tail_reseal_rate"]))
                             else np.nan),
    } for x in hist])
    csv_path = os.path.join(args.outdir, f"情绪面板_{latest}.csv")
    panel.to_csv(csv_path, index=False, encoding="utf-8-sig")

    # 每日市场情绪数据写入 CNE 数据湖 market_sentiment_daily（trade_date=asof）
    try:
        write_sentiment_daily(con, panel, latest, args.db, args.store_dir)
    except Exception as exc:  # noqa: BLE001
        print(f"写入 market_sentiment_daily 失败（忽略）：{exc!r}")

    print(report)
    print(f"\n已写：\n  {md_path}\n  {csv_path}")
    if args.no_email:
        return 0
    return handle_email(args, latest, report, md_path, csv_path, stage, score)


if __name__ == "__main__":
    raise SystemExit(main())
