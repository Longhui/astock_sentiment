#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""个股趋势能量强弱判断（日线级别）

核心三件事交叉确认：
  1) 均线：MA20 定环境（背景线），MA5/MA10 定短线强弱，MA5/10/20 排列定能量等级，回踩行为定承接；
  2) 日线量价：上涨日是否放量、回调日是否缩量；量比（当日量 ÷ 前 5 日均量）判断放量/缩量；
  3) K 线形态：实体阳线 / 长上影 / 长下影 / 放量长阴 / 连续小阳缩量，判断多空主导。

输出：每只股票的逐项明细 + 能量评分（0–100）+ 五档评级（强/偏强/中性/偏弱/弱）+ 操作提示。

数据源：CNE 数据湖 daily_bars_adj（前复权 qfq_open/high/low/close + volume 股数）。

用法：
  python stock_energy.py 002583
  python stock_energy.py 002583,300369,688696
  python stock_energy.py 海能达 绿盟科技 极米科技
  python stock_energy.py 002583 --asof 2026-12-18 --outdir D:/reports

口径说明（默认参数，均可在代码顶部常量里调整）：
  - 均线方向：当前 MA 高于 3 个交易日前 → 向上；低于 → 向下
  - 量比 = 当日成交量 ÷ 前 5 个交易日均量（不含当日）
  - 阳线/阴线：收盘 > 开盘 / 收盘 < 开盘
  - 放量：量比 ≥ 1.5；缩量：量比 < 0.8；地量：< 0.5
  - 均线粘合：MA5/10/20 最大值与最小值之差 ≤ MA20 × 1.5%
  - 长上影/长下影：影线 ≥ 实体 2 倍 且 影线占全天振幅 ≥ 40% 且长度 ≥ 收盘价 1.5%
  - 放量长阴：阴线、实体跌幅 ≥ 3% 且量比 ≥ 1.5
  - 能量分（0-100）构成：均线环境 25 + 短线强弱 15 + 均线排列 15 + 量价配合 25 + K线形态 10 + 回踩承接 10
  - 评级：≥75 强 / 60–74 偏强 / 45–59 中性 / 30–44 偏弱 / <30 弱
"""
from __future__ import annotations

import argparse
import os

import duckdb
import numpy as np
import pandas as pd

DB_DEFAULT = r"F:\work\ai-berkshire\data\cnequity\duckdb\cnequity.duckdb"

DIR_LOOKBACK = 3          # 均线方向：与 3 个交易日前比较
SUPPORT_LOOKBACK = 30     # 回踩承接回溯窗口（交易日）
STICKY_PCT = 1.5          # 均线粘合阈值：三者极差 / MA20 <= 1.5%
VOL_EXPAND = 1.5          # 放量阈值
VOL_SHRINK = 0.8          # 缩量阈值
VOL_DRY = 0.5             # 地量阈值
LONG_SHADOW_BODY_RATIO = 2.0
LONG_SHADOW_RANGE = 0.40
LONG_SHADOW_PCT = 1.5
BIG_YIN_PCT = 3.0


# ---------------------------------------------------------------------------
def resolve_symbol(con, token: str) -> tuple[str, str]:
    """把 代码/名称 解析为 (symbol, name)。"""
    t = str(token).strip()
    if not t:
        raise SystemExit("空代码")
    # 代码带后缀
    if "." in t and len(t.split(".")[-1]) == 2:
        sym = t.upper()
        r = con.execute("select symbol, name from instruments where symbol=?", [sym]).fetchone()
        return (sym, r[1] if r else sym)
    # 6 位数字代码
    if t.isdigit() and len(t) == 6:
        if t.startswith("6"):
            sym = f"{t}.SH"
        elif t.startswith(("8", "4", "92")):
            sym = f"{t}.BJ"
        else:
            sym = f"{t}.SZ"
        r = con.execute("select symbol, name from instruments where symbol=?", [sym]).fetchone()
        if r is None:
            # 可能是深市 0/3 前缀之外的代码，尝试通配
            r = con.execute("select symbol, name from instruments where symbol like ? limit 1", [f"{t}.%"]).fetchone()
        if r is None:
            raise SystemExit(f"找不到代码：{t}")
        return str(r[0]), str(r[1])
    # 名称：先精确再模糊
    r = con.execute("select symbol, name from instruments where name=? limit 1", [t]).fetchone()
    if r is None:
        r = con.execute("select symbol, name from instruments where name like ? order by length(name) limit 1",
                        [f"%{t}%"]).fetchone()
    if r is None:
        raise SystemExit(f"找不到股票：{t}")
    return str(r[0]), str(r[1])


def load_bars(con, symbol: str, asof: str, days: int = 160) -> pd.DataFrame:
    g = con.execute(f"""
        with d as (
          select distinct trade_date from daily_bars_adj
          where trade_date <= DATE '{asof}'
          order by trade_date desc limit {int(days)}
        )
        select b.trade_date,
               b.qfq_open as open, b.qfq_high as high, b.qfq_low as low,
               b.qfq_close as close, b.volume, b.amount
        from daily_bars_adj b join d using(trade_date)
        where b.symbol = ? and b.qfq_close is not null and b.qfq_close > 0
        order by b.trade_date
    """, [symbol]).fetchdf().reset_index(drop=True)
    return g


def _dir(ma: pd.Series) -> int:
    """均线方向：与 DIR_LOOKBACK 个交易日前比较。1=向上 -1=向下 0=走平/数据不足"""
    if len(ma) <= DIR_LOOKBACK:
        return 0
    a, b = ma.iloc[-1], ma.iloc[-1 - DIR_LOOKBACK]
    if pd.isna(a) or pd.isna(b):
        return 0
    if a > b * 1.0001:
        return 1
    if a < b * 0.9999:
        return -1
    return 0


def _vol5_prev(vol: np.ndarray, i: int) -> float:
    """第 i 日之前 5 日（不含当日）均量。"""
    if i < 1:
        return float("nan")
    s = vol[max(0, i - 5):i]
    return float(s.mean()) if len(s) else float("nan")


# ---------------------------------------------------------------------------
def analyze_energy(g: pd.DataFrame, support_window: int = SUPPORT_LOOKBACK) -> dict:
    c = g["close"].to_numpy(float)
    o = g["open"].to_numpy(float)
    h = g["high"].to_numpy(float)
    l = g["low"].to_numpy(float)
    v = g["volume"].to_numpy(float)
    n = len(g)
    close = float(c[-1]); open_ = float(o[-1]); high = float(h[-1]); low = float(l[-1])
    prev_c = float(c[-2]) if n >= 2 else close
    chg_pct = (close / prev_c - 1) * 100 if prev_c > 0 else 0.0

    ma5 = pd.Series(c).rolling(5).mean()
    ma10 = pd.Series(c).rolling(10).mean()
    ma20 = pd.Series(c).rolling(20).mean()
    ma5v, ma10v, ma20v = float(ma5.iloc[-1]), float(ma10.iloc[-1]), float(ma20.iloc[-1])
    d5, d10, d20 = _dir(ma5), _dir(ma10), _dir(ma20)

    # ---------- 1) 均线：环境 / 短线强弱 / 排列 ----------
    above_ma20 = close > ma20v
    if above_ma20 and d20 > 0:
        env = "偏多"
    elif (not above_ma20) and d20 < 0:
        env = "偏空"
    elif above_ma20 and d20 < 0:
        env = "中性偏多（MA20 下方压力未消/均线未拐头）" if False else "中性（价在 MA20 上但 MA20 仍向下）"
    elif (not above_ma20) and d20 > 0:
        env = "中性（MA20 向上但价跌破）"
    else:
        env = "中性（MA20 走平）"
    env_bull = above_ma20 and d20 > 0
    env_bear = (not above_ma20) and d20 < 0

    above5, above10 = close > ma5v, close > ma10v
    # 连续站上 MA5 & MA10 天数
    above_both_days = 0
    for i in range(n - 1, -1, -1):
        if i < 4 or pd.isna(ma10.iloc[i]) or pd.isna(ma5.iloc[i]):
            break
        if c[i] > ma5.iloc[i] and c[i] > ma10.iloc[i]:
            above_both_days += 1
        else:
            break
    if above5 and above10 and d5 > 0 and d10 > 0:
        short_state = "强势"
        short_detail = f"收盘连续 {above_both_days} 日站上 MA5/MA10，且两线向上"
    elif (not above5) and (not above10) and (d5 < 0 or d10 < 0):
        short_state = "转弱"
        short_detail = "收盘跌破 MA5 与 MA10，短线均线走弱"
    elif above5 and above10:
        short_state = "偏强（在均线上方但均线方向未齐）"
        short_detail = f"收盘站上 MA5/MA10（连续 {above_both_days} 日），但均线方向未同时向上"
    elif (not above5) and (not above10):
        short_state = "偏弱（跌破均线但均线方向未转空）"
        short_detail = "收盘在 MA5/MA10 下方"
    else:
        short_state = "中性（夹在 MA5/MA10 之间）"
        short_detail = "MA5/MA10 上下交错，方向不明"

    spread = (max(ma5v, ma10v, ma20v) - min(ma5v, ma10v, ma20v)) / ma20v * 100 if ma20v > 0 else np.nan
    all_up = d5 > 0 and d10 > 0 and d20 > 0
    all_down = d5 < 0 and d10 < 0 and d20 < 0
    if ma5v > ma10v > ma20v and all_up:
        align = "多头排列（能量最强）"
        align_score = 15.0
    elif ma5v < ma10v < ma20v and all_down:
        align = "空头排列（能量最弱）"
        align_score = 0.0
    elif pd.notna(spread) and spread <= STICKY_PCT:
        align = f"粘合（MA5/10/20 极差 {spread:.2f}% ≤ {STICKY_PCT}%，方向待选，等发散）"
        align_score = 7.5
    elif ma5v > ma10v > ma20v:
        align = "多头排列雏形（MA5>MA10>MA20，但并非全部向上）"
        align_score = 10.0
    elif ma5v < ma10v < ma20v:
        align = "空头排列雏形（MA5<MA10<MA20，但并非全部向下）"
        align_score = 4.0
    else:
        align = "均线交错（方向不明）"
        align_score = 6.0

    # 均线环境得分 0–25：位置 50% + MA20 方向 50%
    env_score = 25.0 * (0.5 * float(above_ma20) + 0.5 * (1.0 if d20 > 0 else 0.0))
    # 短线强弱得分 0–15：价>MA5、价>MA10、MA5 向上、MA10 向上 各占 1/4
    short_score = 15.0 * (float(above5) + float(above10) + float(d5 > 0) + float(d10 > 0)) / 4.0

    # ---------- 2) 量价 ----------
    vol_prev5 = _vol5_prev(v, n - 1)
    vol_ratio = v[-1] / vol_prev5 if (vol_prev5 and vol_prev5 > 0) else np.nan
    if pd.isna(vol_ratio):
        vol_state = "数据不足"
    elif vol_ratio >= VOL_EXPAND:
        vol_state = "放量"
    elif vol_ratio < VOL_DRY:
        vol_state = "地量"
    elif vol_ratio < VOL_SHRINK:
        vol_state = "缩量"
    else:
        vol_state = "平量"

    is_yang = close > open_
    is_yin = close < open_
    # 一字板时 open==close，用相对前收方向判断阴阳
    up_day = is_yang or (close == open_ and close > prev_c)
    dn_day = is_yin or (close == open_ and close < prev_c)
    _rng_today = high - low
    today_vol_tag = ""
    today_vol_score = 5.0
    if _rng_today <= 1e-9 and chg_pct > 0:
        today_vol_tag = "一字涨停（缩量封板/一致预期，量能需放量确认）"
        today_vol_score = 8.0
    elif _rng_today <= 1e-9 and chg_pct < 0:
        today_vol_tag = "一字跌停（缩量封死，空头）"
        today_vol_score = 0.0
    elif up_day and vol_ratio >= VOL_EXPAND:
        today_vol_tag = "放量上涨（资金推动）"
        today_vol_score = 10.0
    elif up_day and vol_ratio < VOL_SHRINK:
        today_vol_tag = "缩量上涨（跟风不足/控盘，次日需补量收阳确认）"
        today_vol_score = 5.0
    elif up_day:
        today_vol_tag = "平量上涨"
        today_vol_score = 7.0
    elif dn_day and vol_ratio >= VOL_EXPAND:
        if close < ma5v or close < ma10v:
            today_vol_tag = "放量下跌且股价在短期均线下方（抛压沉重，能量转空）"
            today_vol_score = 0.0
        else:
            today_vol_tag = "放量回调（仍在均线上方，观察承接）"
            today_vol_score = 3.0
    elif dn_day and vol_ratio < VOL_SHRINK:
        today_vol_tag = "缩量回调（抛压衰竭，健康）"
        today_vol_score = 7.5
    elif dn_day:
        today_vol_tag = "平量下跌"
        today_vol_score = 3.0
    else:
        today_vol_tag = "十字星/平盘"

    # 近 10 日量价配合计数
    look = min(10, n - 1)
    cnt = dict(放量涨=0, 缩量涨=0, 放量跌=0, 缩量跌=0, 其他=0)
    for i in range(n - look, n):
        if i <= 0:
            continue
        vp = _vol5_prev(v, i)
        if not vp or vp <= 0:
            continue
        r = v[i] / vp
        up_day = c[i] > o[i] or (c[i] == o[i] and c[i] > c[i - 1])
        dn_day = c[i] < o[i] or (c[i] == o[i] and c[i] < c[i - 1])
        if up_day and r >= VOL_EXPAND:
            cnt["放量涨"] += 1
        elif up_day and r < VOL_SHRINK:
            cnt["缩量涨"] += 1
        elif dn_day and r >= VOL_EXPAND:
            cnt["放量跌"] += 1
        elif dn_day and r < VOL_SHRINK:
            cnt["缩量跌"] += 1
        else:
            cnt["其他"] += 1
    health_raw = 50 + 8 * (cnt["放量涨"] - cnt["缩量涨"]) + 8 * (cnt["缩量跌"] - cnt["放量跌"])
    health_raw = float(np.clip(health_raw, 0, 100))
    if (cnt["放量涨"] > cnt["缩量涨"] and cnt["缩量跌"] >= cnt["放量跌"]):
        vp_verdict = "能量健康（放量上涨 + 缩量回调）"
    elif (cnt["缩量涨"] >= cnt["放量涨"] and cnt["放量跌"] > cnt["缩量跌"]):
        vp_verdict = "能量虚弱（缩量上涨 + 放量下跌）"
    else:
        vp_verdict = "量价混合（无明显一边倒）"
    vp_score = health_raw / 100.0 * 15.0 + today_vol_score  # 0–25

    # 位置（60 日）用于量比解读
    w60 = c[-60:] if n >= 60 else c
    lo60, hi60 = float(w60.min()), float(w60.max())
    pos60 = (close - lo60) / (hi60 - lo60) * 100 if hi60 > lo60 else 50.0
    pos_tag = "高位" if pos60 >= 80 else ("低位" if pos60 <= 20 else "中位")

    # ---------- 3) K 线形态 ----------
    rng = high - low
    body = abs(close - open_)
    upper = high - max(close, open_)
    lower = min(close, open_) - low
    pos_in_rng = (close - low) / rng if rng > 0 else 0.5
    body_ratio = body / rng if rng > 0 else 0.0
    kline = "普通 K 线"
    kline_score = 5.0
    if rng <= 1e-9:
        if chg_pct > 0:
            kline, kline_score = "一字涨停（缩量一致）", 7.0
        elif chg_pct < 0:
            kline, kline_score = "一字跌停（空头）", 0.0
        else:
            kline, kline_score = "停牌/无波动", 5.0
    else:
        long_upper = (upper >= LONG_SHADOW_BODY_RATIO * body and upper / rng >= LONG_SHADOW_RANGE
                      and upper / close * 100 >= LONG_SHADOW_PCT)
        long_lower = (lower >= LONG_SHADOW_BODY_RATIO * body and lower / rng >= LONG_SHADOW_RANGE
                      and lower / close * 100 >= LONG_SHADOW_PCT)
        if is_yin and (open_ - close) / prev_c * 100 >= BIG_YIN_PCT and (not pd.isna(vol_ratio)) and vol_ratio >= VOL_EXPAND:
            kline, kline_score = "放量长阴（空头主导，能量向下）", 0.0
        elif long_upper and (not long_lower):
            kline, kline_score = "长上影线（上方抛压重，冲高回落）", 2.0
        elif long_lower and is_yang and pos_in_rng >= 0.5:
            kline, kline_score = "长下影阳线（下方有承接，需次日确认止跌）", 6.0
        elif long_lower:
            kline, kline_score = "长下影线（下方承接，需次日确认）", 4.0
        elif is_yang and pos_in_rng >= 0.75 and body_ratio >= 0.5:
            kline, kline_score = "实体阳线收盘接近最高（多头主导）", 10.0
        elif is_yang:
            kline, kline_score = "普通阳线", 7.0
        elif is_yin:
            kline, kline_score = "普通阴线", 3.0
        else:
            kline, kline_score = "十字星（多空平衡）", 5.0
    # 连续小阳缩量推升
    if kline in ("普通阳线", "实体阳线收盘接近最高"):
        consec, ok_small = 0, True
        for i in range(n - 1, max(-1, n - 6), -1):
            if c[i] > o[i] and i > 0 and (c[i] / c[i - 1] - 1) * 100 < 2.0:
                vp = _vol5_prev(v, i)
                if vp and v[i] >= vp:
                    ok_small = False
                consec += 1
            else:
                break
        if consec >= 3 and ok_small:
            kline += "；连续小阳缩量推升（控盘或跟风不足，需放量确认）"
            kline_score = min(kline_score, 6.0)

    # ---------- 4) 回踩承接 ----------
    hold_ok, broken = None, None
    lb = min(int(support_window), n - 1)
    for i in range(n - 1, max(0, n - lb) - 1, -1):
        if i < 20:
            continue
        mas_here = {"MA5": float(ma5.iloc[i]), "MA10": float(ma10.iloc[i]), "MA20": float(ma20.iloc[i])}
        vp = _vol5_prev(v, i)
        for nm, mv in mas_here.items():
            if not np.isfinite(mv) or mv <= 0 or not vp:
                continue
            touched = l[i] <= mv * 1.005          # 回踩触及/接近均线
            if not touched:
                continue
            # 有效承接：回踩当日缩量 & 收盘站回均线（或收在均线上方）
            if v[i] < vp and c[i] >= mv * 0.998:
                if hold_ok is None:
                    hold_ok = f"{str(g.trade_date.iloc[i])[:10]} 回踩 {nm}({mv:.2f}) 缩量（量比 {v[i]/vp:.2f}）不破并收回 → 承接有效"
            # 结构破坏：放量跌破 & 之后未收回（按各日当天的同一条均线动态判断"收回"）
            if v[i] > VOL_EXPAND * vp and c[i] < mv * 0.995:
                ma_series = {"MA5": ma5, "MA10": ma10, "MA20": ma20}[nm]
                recovered = False
                for j in range(i + 1, n):
                    mj = ma_series.iloc[j]
                    if pd.notna(mj) and c[j] >= mj:
                        recovered = True
                        break
                if not recovered and broken is None:
                    broken = f"{str(g.trade_date.iloc[i])[:10]} 放量跌破 {nm}({mv:.2f})（量比 {v[i]/vp:.2f}）且未收回 → 结构破坏"
    if broken:
        support_state, support_score = "结构破坏", 0.0
        support_detail = broken
    elif hold_ok:
        support_state, support_score = "承接有效", 10.0
        support_detail = hold_ok
    else:
        support_state, support_score = "近期无明显回踩", 5.0
        support_detail = f"近 {support_window} 日未出现回踩均线的测试"

    # ---------- 总分 ----------
    kline_raw = kline.split("；")[0]
    score = env_score + short_score + align_score + vp_score + kline_score + support_score
    score = float(np.clip(score, 0, 100))
    # 三者交叉确认的降级/封顶规则（避免"均线强但量价/形态背离"仍拿高分）
    adjustments: list[str] = []
    if vp_verdict.startswith("能量虚弱") and score > 70:
        adjustments.append("量价配合「能量虚弱」（缩量上涨+放量下跌）→ 总分封顶 70（最高偏强）")
        score = 70.0
    if "放量下跌" in today_vol_tag and today_vol_score == 0.0:
        adjustments.append("出现「放量下跌且跌破短期均线」危险信号 → 总分 -10 且封顶 59（最高中性）")
        score = min(score - 10.0, 59.0)
    if kline_raw.startswith("放量长阴") and score > 44:
        adjustments.append("K线为「放量长阴」（空头主导）→ 总分封顶 44（最高偏弱）")
        score = 44.0
    if support_state == "结构破坏" and score > 44:
        adjustments.append("回踩「放量跌破均线未收回」结构破坏 → 总分封顶 44（最高偏弱）")
        score = 44.0
    if env_bear and score > 44:
        adjustments.append("MA20 环境偏空（价在 MA20 下方且 MA20 向下）→ 总分封顶 44（最高偏弱）")
        score = 44.0
    score = float(np.clip(score, 0, 100))
    if score >= 75:
        grade = "强"
    elif score >= 60:
        grade = "偏强"
    elif score >= 45:
        grade = "中性"
    elif score >= 30:
        grade = "偏弱"
    else:
        grade = "弱"

    # 关键提醒
    notes = []
    if env_bear:
        notes.append("MA20 下方且向下：环境偏空，仓位收缩")
    if short_state == "转弱":
        notes.append("跌破 MA5/MA10 且收不回：短线转弱")
    if is_yin and (not pd.isna(vol_ratio)) and vol_ratio >= VOL_EXPAND and (close < ma5v or close < ma10v):
        notes.append("放量下跌且位于短期均线下方：抛压沉重，能量转空危险信号")
    if is_yang and vol_ratio < VOL_SHRINK:
        notes.append("缩量上涨：次日需补量收阳确认，若仍缩量滞涨则兑现")
    if "长上影" in kline:
        notes.append("长上影：上方抛压重，能量受阻")
    if kline.startswith("放量长阴"):
        notes.append("放量长阴：空头主导当日博弈")
    if "连续小阳缩量" in kline:
        notes.append("连续小阳缩量推升：需放量确认")
    if support_state == "结构破坏":
        notes.append("放量跌破均线未收回：结构破坏")
    if align.startswith("粘合"):
        notes.append("均线粘合：方向待选，等发散后再跟随")
    if not notes:
        notes.append("均线/量价/K线未见明显警示信号")

    action = {
        "强": "能量强：持股为主，回踩 MA5/MA10 缩量承接有效可低吸；放量长阴或跌破 MA10 收不回则减仓",
        "偏强": "能量偏强：顺势持有/回踩低吸，不追高；关注均线与量能是否继续配合",
        "中性": "能量中性：方向待选，轻仓或观望，等均线发散 + 放量阳线确认方向",
        "偏弱": "能量偏弱：控制仓位，反弹减仓；等站回 MA10/MA20 且缩量企稳再考虑",
        "弱": "能量弱：空头主导，回避/空仓；等止跌（缩量 + 收回 MA5 + 均线走平）再观察",
    }[grade]

    return dict(
        symbol=None, name=None, date=str(g.trade_date.iloc[-1])[:10],
        close=close, chg_pct=round(chg_pct, 2), vol_ratio=vol_ratio, vol_state=vol_state,
        pos60=round(pos60, 1), pos_tag=pos_tag,
        open=open_, high=high, low=low, prev_close=prev_c,
        ma5=ma5v, ma10=ma10v, ma20=ma20v, d5=d5, d10=d10, d20=d20,
        env=env, env_bull=env_bull, env_bear=env_bear,
        short_state=short_state, short_detail=short_detail, above_both_days=above_both_days,
        align=align, spread=spread,
        vol5_prev=vol_prev5, today_vol_tag=today_vol_tag, vp_counts=cnt,
        health_raw=health_raw, vp_verdict=vp_verdict,
        kline=kline, kline_raw=kline_raw,
        support_state=support_state, support_detail=support_detail,
        scores=dict(env=round(env_score, 1), short=round(short_score, 1), align=round(align_score, 1),
                    vp=round(vp_score, 1), kline=round(kline_score, 1), support=round(support_score, 1)),
        score=round(score, 1), grade=grade, notes=notes, action=action,
        adjustments=adjustments,
    )


# ---------------------------------------------------------------------------
DIR_CN = {1: "↑ 向上", -1: "↓ 向下", 0: "→ 走平"}


def fmt_report(r: dict) -> str:
    L = []
    L.append(f"## {r['symbol']} {r['name']} · {r['date']}")
    L.append("")
    L.append(f"- 收盘 **{r['close']:.2f}**（{r['chg_pct']:+.2f}%），量比 **{r['vol_ratio']:.2f}**（{r['vol_state']}，"
             f"当日量/前5日均量），60 日位置 {r['pos60']:.0f}%（{r['pos_tag']}）")
    L.append(f"- **能量评分 {r['score']:.0f} / 100 → 评级：{r['grade']}**")
    L.append(f"- 操作提示：{r['action']}")
    L.append("")
    L.append("| 维度 | 结论 | 明细 | 得分 |")
    L.append("|---|---|---|---:|")
    L.append(f"| ① MA20 环境 | {r['env']} | 收盘 {r['close']:.2f} vs MA20 {r['ma20']:.2f}"
             f"（{'上方' if r['close'] > r['ma20'] else '下方'}）；MA20 {DIR_CN[r['d20']]} | {r['scores']['env']:.1f}/25 |")
    L.append(f"| ② MA5/10 短线强弱 | {r['short_state']} | MA5 {r['ma5']:.2f}（{DIR_CN[r['d5']]}）/ MA10 {r['ma10']:.2f}（{DIR_CN[r['d10']]}）；"
             f"{r['short_detail']} | {r['scores']['short']:.1f}/15 |")
    L.append(f"| ③ 均线排列 | {r['align']} | MA5/10/20 = {r['ma5']:.2f}/{r['ma10']:.2f}/{r['ma20']:.2f}，"
             f"极差 {r['spread']:.2f}% | {r['scores']['align']:.1f}/15 |")
    c_ = r["vp_counts"]
    L.append(f"| ④ 日线量价 | {r['vp_verdict']} | 今日：{r['today_vol_tag']}；近 10 日：放量涨 {c_['放量涨']} / 缩量涨 {c_['缩量涨']}"
             f" / 放量跌 {c_['放量跌']} / 缩量跌 {c_['缩量跌']}（量价健康度 {r['health_raw']:.0f}/100） | {r['scores']['vp']:.1f}/25 |")
    L.append(f"| ⑤ K 线形态 | {r['kline']} | 开 {r['open']:.2f} 高 {r['high']:.2f} 低 {r['low']:.2f} 收 {r['close']:.2f} | {r['scores']['kline']:.1f}/10 |")
    L.append(f"| ⑥ 回踩承接 | {r['support_state']} | {r['support_detail']} | {r['scores']['support']:.1f}/10 |")
    L.append("")
    L.append("**综合判断流程：**")
    L.append(f"1. 环境（MA20）：{r['env']}")
    L.append(f"2. 短线（MA5/MA10）：{r['short_state']} —— {r['short_detail']}")
    L.append(f"3. 量价配合：{r['vp_verdict']}")
    L.append(f"4. K 线多空：{r['kline']}")
    L.append(f"5. 均线排列：{r['align']}")
    L.append("")
    L.append("**提醒：**")
    for nt in r["notes"]:
        L.append(f"- {nt}")
    L.append("")
    if r.get("adjustments"):
        L.append("**评分修正（交叉确认）：**")
        for a in r["adjustments"]:
            L.append(f"- {a}")
        L.append("")
    return "\n".join(L)


def main() -> int:
    ap = argparse.ArgumentParser(description="个股趋势能量强弱判断（日线：均线 × 量价 × K线）")
    ap.add_argument("symbols", nargs="+", help="股票代码或名称，可多个（空格或逗号分隔）")
    ap.add_argument("--db", default=DB_DEFAULT, help="CNEquity duckdb 路径")
    ap.add_argument("--asof", default=None, help="YYYY-MM-DD；默认数据湖最新交易日")
    ap.add_argument("--days", type=int, default=160, help="加载多少交易日")
    ap.add_argument("--support-window", type=int, default=SUPPORT_LOOKBACK,
                    help=f"回踩承接回溯窗口（交易日，默认 {SUPPORT_LOOKBACK}）")
    ap.add_argument("--outdir", default=".", help="输出目录")
    ap.add_argument("--no-file", action="store_true", help="只打印，不写 md 文件")
    args = ap.parse_args()

    tokens = []
    for s in args.symbols:
        tokens.extend([x for x in s.replace("，", ",").split(",") if x.strip()])

    con = duckdb.connect(args.db, read_only=True)
    asof = args.asof or str(con.execute("select max(trade_date) from daily_bars_adj").fetchone()[0])
    print(f"db={args.db}\nasof={asof}  symbols={tokens}")

    results = []
    for t in tokens:
        sym, name = resolve_symbol(con, t)
        g = load_bars(con, sym, asof, args.days)
        if len(g) < 25:
            print(f"[跳过] {sym} {name}: 数据不足（{len(g)} 根）")
            continue
        r = analyze_energy(g, args.support_window)
        r["symbol"], r["name"] = sym, name
        results.append(r)
    if not results:
        print("无可用结果")
        return 1

    L = [f"# 个股趋势能量报告 · {asof}", ""]
    L.append("| 代码 | 名称 | 收盘 | 涨跌幅 | 量比 | MA环境 | 排列 | 量价 | K线 | 能量分 | 评级 |")
    L.append("|---|---|---:|---:|---:|---|---|---|---|---:|---|")
    for r in results:
        L.append(f"| {r['symbol']} | {r['name']} | {r['close']:.2f} | {r['chg_pct']:+.2f}% | {r['vol_ratio']:.2f} | "
                 f"{r['env']} | {r['align'].split('（')[0]} | {r['vp_verdict'].split('（')[0]} | "
                 f"{r['kline_raw']} | **{r['score']:.0f}** | **{r['grade']}** |")
    L.append("")
    for r in results:
        L.append(fmt_report(r))
    L.append("---")
    L.append("口径：均线方向=当前 MA 较 3 个交易日前；量比=当日量 ÷ 前 5 日均量；放量≥1.5、缩量<0.8；"
             "能量分 = 均线环境25 + 短线强弱15 + 均线排列15 + 量价配合25 + K线10 + 回踩承接10；"
             "评级 ≥75 强 / 60-74 偏强 / 45-59 中性 / 30-44 偏弱 / <30 弱。仅供研究参考，不构成投资建议。")
    report = "\n".join(L)
    print("\n" + report)
    if not args.no_file:
        os.makedirs(args.outdir, exist_ok=True)
        path = os.path.join(args.outdir, f"趋势能量_{asof}.md")
        with open(path, "w", encoding="utf-8") as f:
            f.write(report)
        print(f"\n已写：{path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
