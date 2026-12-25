#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CNE 数据湖选股：爬坡 + 接近一年高点 + 站上 60 线 + 回调高点抬高。

筛选条件（全部满足）：
  1. 最新收盘价 > 最近 N 个交易日最高收盘价的 90%（N 默认 120≈半年；--high-window 可调）；
  2. 最新收盘价 > MA60（站上 MA60）；
  3. 台阶向上 + 回调（默认 --c3-mode stair；可切回 strict 原版）；
  4. 爬坡：MA20>MA60、MA60 20 日上升、60 日斜率>0、R² ≥ 默认 0.30、最新价>MA20；
  5. 综合评分（含多头排列分）> 默认 70 分（--min-score，<=0 关闭）。
  2. 最新收盘价 > MA60（60 日简单均线）；
  3. 最近 3 个月（默认 63 个交易日）内，至少 2 个「回调后的反弹高点」，
     且这些高点依次抬高；相邻高点之间至少有一次 >=3% 的回调；
  4. 处于爬坡阶段：MA20 > MA60、MA60 较 20 日前上升、近 N 日（默认30，--r2-window）回归斜率 > 0
     且 R² >= 0.5、最新价 > MA20。

用法：
  python stock_screener.py                    # 用数据湖最新交易日
  python stock_screener.py --asof 2026-12-08
  python stock_screener.py --exclude-st --top 30 --pullback 0.03
  python stock_screener.py --c3-mode stair --r2-min 0.3   # 放宽"趋势向上"口径
  python stock_screener.py --high-window 120              # 高点回看改成半年（默认 250 日）
  python stock_screener.py --min-mv 50 --max-mv 200       # 总市值筛选（亿元，默认不启用）
  python stock_screener.py --min-turnover 7               # 近20日平均换手率>7%（默认启用）
  python stock_screener.py --email            # 强制发送邮件（未配置凭据则报错）
  python stock_screener.py --email-preview    # 只生成 .eml 预览，不发信
输出：
  选股结果_<asof>.csv / 选股结果_<asof>.md（默认写到当前目录）
  CNE 数据湖 screener_results 表（intraday_lake/screener_results/trade_date=<下一交易日>.parquet
    + duckdb 视图；盘后由 fetch_intraday 回填当日涨幅）
邮件：
  通过 163 邮箱 SMTP 发送（默认 smtp.163.com:465 SSL），附件为 CSV + MD。
  凭据读取环境变量或 KEY=VALUE 配置文件（--mail-env，默认工作目录 .mail.env）：
    SCREENER_SMTP_USER   发件 163 账号，如 you@163.com
    SCREENER_SMTP_PASS   「客户端授权码」（不是登录密码）
    SCREENER_MAIL_TO     收件人，逗号分隔，默认发给发件人自己
  只要凭据已配置，运行结束会自动发信；--no-email 可关闭。
"""
from __future__ import annotations

import argparse
import os
import smtplib
import ssl
import sys
from datetime import date
from email.message import EmailMessage
from email.utils import formataddr
from html import escape

import duckdb
import numpy as np
import pandas as pd

DB_DEFAULT = r"F:\work\ai-berkshire\data\cnequity\duckdb\cnequity.duckdb"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STORE_DEFAULT = os.path.join(SCRIPT_DIR, "intraday_lake")

RESULT_COLS = ["symbol", "name", "close", "total_mv", "ratio_250high", "close_vs_ma60",
               "ma10", "ma20", "ma30", "ma60", "ma_bull", "ma_score",
               "avg_turnover", "turn_trend_pct", "turn_score",
               "ma60_slope_20d", "slope_60d_pct", "r2_60d", "pivot_n",
               "max_pullback", "pivot_highs", "score", "last_date"]

# 数据湖 screener_results 表列：选股信息（本脚本写入）；
# 当日表现列（perf_*/open_pct/chg_pct/status/perf_updated_at）由 fetch_intraday.py 盘后回填，
# 本脚本写快照时不带这些列（union_by_name 视图自动补 NULL / 取已回填文件的类型）
SCREENER_RESULTS_COLS = [
    "trade_date", "sel_date", "rank", "symbol", "name", "close", "total_mv",
    "ratio_250high", "score", "energy_score", "energy_grade", "energy_env",
    "energy_align", "energy_vp", "energy_kline", "energy_support", "energy_action",
    "hist7_count", "hist14_count", "created_at",
]


def _mv_desc(args) -> str:
    """市值筛选条件的中文描述；未启用返回空串。"""
    if args.min_mv > 0 or args.max_mv > 0:
        lo = f"{args.min_mv:g}" if args.min_mv > 0 else "0"
        hi = f"{args.max_mv:g}" if args.max_mv > 0 else "不限"
        return f"总市值 {lo}–{hi} 亿"
    return ""


def pivot_highs(values: np.ndarray, order: int = 3) -> list[int]:
    """局部高点：比左右各 order 根都高（唯一最大值）。"""
    n = len(values)
    out = []
    for i in range(order, n - order):
        left = values[i - order:i]
        right = values[i + 1:i + order + 1]
        if values[i] > left.max() and values[i] > right.max():
            out.append(i)
    return out


def update_selection_history(path: str, asof: str, res: pd.DataFrame) -> pd.DataFrame:
    """把当日入选名单写入/覆盖到历史文件（trade_date, symbol, name, score）。"""
    cols = ["trade_date", "symbol", "name", "score"]
    hist = None
    if os.path.exists(path):
        try:
            hist = pd.read_csv(path, dtype={"symbol": str})
        except Exception:  # noqa: BLE001
            hist = None
    if hist is None or hist.empty or "trade_date" not in hist.columns:
        hist = pd.DataFrame(columns=cols)
    hist["trade_date"] = hist["trade_date"].astype(str)
    hist["symbol"] = hist["symbol"].astype(str)
    hist = hist[hist["trade_date"] != asof]
    new = res[["symbol", "name", "score"]].copy()
    new["symbol"] = new["symbol"].astype(str)
    new["trade_date"] = asof
    hist = pd.concat([hist, new[cols]], ignore_index=True)
    hist = hist.drop_duplicates(subset=["trade_date", "symbol"], keep="last")
    hist = hist.sort_values(["trade_date", "symbol"])
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    hist.to_csv(path, index=False, encoding="utf-8-sig")
    return hist


def recent_selection_counts(con, hist: pd.DataFrame, asof: str, window: int = 7) -> dict[str, int]:
    """统计近 window 个交易日（含 asof）每只股票在历史中出现的次数。"""
    dates = [str(r[0]) for r in con.execute(f"""
        select distinct trade_date from daily_bars_adj
        where trade_date <= CAST(? AS DATE) order by trade_date desc limit {int(window)}
    """, [asof]).fetchall()]
    h = hist[hist["trade_date"].isin(dates)]
    cnt = h.groupby("symbol")["trade_date"].nunique()
    return {str(k): int(v) for k, v in cnt.items()}


def _screener_results_src(con, store_dir: str) -> str | None:
    """screener_results 的可查询数据源：优先数据湖视图（有数据），否则回退本地 parquet；都没有返回 None。"""
    try:
        n = con.execute("select count(*) from screener_results").fetchone()[0]
        if n and n > 0:
            return "screener_results"
    except Exception:  # noqa: BLE001
        pass
    d = os.path.join(store_dir, "screener_results")
    if os.path.isdir(d) and any(f.endswith(".parquet") for f in os.listdir(d)):
        glob_p = os.path.join(d, "*.parquet").replace("\\", "/")
        return f"read_parquet('{glob_p}', union_by_name = true)"
    return None


def recent_selection_counts_lake(con, asof: str, window: int, today_symbols,
                                 store_dir: str) -> dict[str, int] | None:
    """从数据湖 screener_results 表统计近 window 个交易日（含 asof）每只股票的入选次数。

    窗口口径同 recent_selection_counts（daily_bars_adj 中 <= asof 的最近 window 个交易日）；
    计数 = 窗口中 sel_date < asof 的历史行（按 sel_date 去重）+ 当日入选 today_symbols 各 +1。
    数据源优先视图 screener_results，为空/异常回退本地 intraday_lake/screener_results parquet；
    仍无数据返回 None（调用方回退 选中历史.csv）。
    """
    dates = [str(r[0])[:10] for r in con.execute(f"""
        select distinct trade_date from daily_bars_adj
        where trade_date <= CAST(? AS DATE) order by trade_date desc limit {int(window)}
    """, [asof]).fetchall()]
    if not dates:
        return {}
    asof_s = str(asof)[:10]
    prior = {d for d in dates if d < asof_s}
    src = _screener_results_src(con, store_dir)
    if src is None:
        return None
    try:
        rows = con.execute(
            f"select symbol, CAST(sel_date AS DATE) from {src} "
            "where sel_date >= CAST(? AS DATE) and sel_date < CAST(? AS DATE)",
            [min(dates), asof_s],
        ).fetchall()
    except Exception:  # noqa: BLE001
        return None
    seen: dict[str, set] = {}
    for sym, sd in rows:
        s = str(sd)[:10]
        if s in prior:
            seen.setdefault(str(sym), set()).add(s)
    out = {sym: len(ds) for sym, ds in seen.items()}
    for sym in today_symbols:
        out[str(sym)] = out.get(str(sym), 0) + 1
    return out


def analyze_symbol(closes: np.ndarray, highs: np.ndarray, lows: np.ndarray,
                   swing_window: int, min_pivots: int, min_pullback: float,
                   r2_min: float, c3_mode: str = "strict",
                   high_window: int = 250, r2_mode: str = "log",
                   r2_window: int = 30, ma60_slope_min: float = -0.3,
                   c3_tolerance: float = 0.01) -> dict | None:
    n = len(closes)
    if n < max(250, high_window, r2_window):
        return None
    last = float(closes[-1])

    # 1) 近 high_window 日最高收盘价（默认 250 日；可传 --high-window 缩短，如 120）
    win_high = closes[-high_window:]
    max250 = float(win_high.max())
    ratio = last / max250 if max250 > 0 else 0.0
    c1 = ratio > 0.90

    # 2) MA60
    ma60 = float(closes[-60:].mean())
    c2 = last > ma60
    ma20 = float(closes[-20:].mean())
    ma60_prev = float(closes[-80:-20].mean())
    ma60_slope20 = (ma60 / ma60_prev - 1.0) * 100 if ma60_prev > 0 else float("nan")

    # 均线排列情况：MA10 > MA20 > MA30 > MA60 为完整多头排列
    ma10 = float(closes[-10:].mean())
    ma30 = float(closes[-30:].mean())
    ma_bull = bool(ma10 > ma20 > ma30 > ma60)
    ma_pairs = int(ma10 > ma20) + int(ma20 > ma30) + int(ma30 > ma60)
    # 多头排列评分（满分 10）：三对相邻关系各 2 分 + 完整多头额外 4 分
    ma_score = 2 * ma_pairs + (4 if ma_bull else 0)

    # 3) 最近 3 个月：回调后反弹高点依次抬高（strict）或 三段台阶向上（stair）
    seg = closes[-swing_window:]
    piv = pivot_highs(seg, order=3)
    pivot_vals = [float(seg[i]) for i in piv]
    c3 = False
    pullbacks: list[float] = []
    if c3_mode == "stair":
        # 放宽版：近 swing_window 日三等分，每段最高收盘逐段抬高，
        # 且窗口内从阶段高点至少回撤过一次 >= min_pullback（保留"有回调"的要求）
        k = len(seg) // 3
        m1, m2, m3 = float(seg[:k].max()), float(seg[k:2 * k].max()), float(seg[2 * k:].max())
        # 三段最高收盘：后段 ≥ 前段 × (1 - 容差)，默认 ±1% 容差（0 = 需持平或抬高）
        stair_up = (m3 >= m2 * (1.0 - c3_tolerance)
                    and m2 >= m1 * (1.0 - c3_tolerance))
        run_max = np.maximum.accumulate(seg)
        max_dd = float(((run_max - seg) / run_max).max()) if len(seg) else 0.0
        c3 = stair_up and max_dd >= min_pullback
        pullbacks = [max_dd] if max_dd > 0 else []
    elif len(piv) >= min_pivots:
        increasing = all(pivot_vals[i] > pivot_vals[i - 1] * 1.001
                         for i in range(1, len(pivot_vals)))
        for a, b in zip(piv, piv[1:]):
            low = float(seg[a:b + 1].min())
            if seg[a] > 0:
                pullbacks.append((seg[a] - low) / seg[a])
        c3 = increasing and bool(pullbacks) and max(pullbacks) >= min_pullback

    # 4) 爬坡：回归斜率 + R² + 均线排列
    #    r2_mode="log"（默认）：对近 r2_window 日收盘价取自然对数后做线性回归（看涨跌"速率"的线性度）
    #    r2_mode="price"：直接用收盘价价格水平回归（旧版）
    #    r2_window 默认 30 日（--r2-window 可调，如 60）
    y_price = closes[-r2_window:]
    y = np.log(y_price) if r2_mode == "log" else y_price
    x = np.arange(len(y), dtype=float)
    slope, intercept = np.polyfit(x, y, 1)
    y_hat = slope * x + intercept
    ss_res = float(((y - y_hat) ** 2).sum())
    ss_tot = float(((y - y.mean()) ** 2).sum())
    r2 = 1.0 - ss_res / ss_tot if ss_tot > 0 else 0.0
    if r2_mode == "log":
        slope_pct = (np.exp(slope) - 1.0) * 100.0  # 对数斜率 → 日均涨跌%
    else:
        slope_pct = slope / last * 100 if last > 0 else 0.0
    c4 = (ma20 > ma60 and ma60_slope20 >= ma60_slope_min
          and slope > 0 and r2 >= r2_min and last > ma20)

    return dict(
        close=round(last, 3),
        max250=round(max250, 3),
        ratio_250high=round(ratio * 100, 2),
        ma10=round(ma10, 3),
        ma20=round(ma20, 3),
        ma30=round(ma30, 3),
        ma60=round(ma60, 3),
        ma_bull=ma_bull,
        ma_score=ma_score,
        close_vs_ma60=round((last / ma60 - 1) * 100, 2),
        ma60_slope_20d=round(ma60_slope20, 2),
        slope_60d_pct=round(slope_pct, 3),
        r2_60d=round(r2, 3),
        pivot_n=len(pivot_vals),
        pivot_highs=";".join(f"{v:.2f}" for v in pivot_vals),
        max_pullback=round(max(pullbacks) * 100, 2) if pullbacks else 0.0,
        c1_90pct=c1, c2_above_ma60=c2, c3_higher_highs=c3, c4_climbing=c4,
    )


def _load_mail_env(path: str | None) -> dict[str, str]:
    """读取 KEY=VALUE 形式的邮件配置（如 .mail.env）。"""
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
    """优先级：命令行 > 环境变量 > 配置文件 > 默认值。"""
    if cli_value not in (None, ""):
        return str(cli_value)
    return os.environ.get(key) or cfg.get(key) or default


def build_result_email(asof: str, res: pd.DataFrame, stats: dict, sample: int,
                       csv_path: str, md_path: str, sender: str,
                       recipients: list[str], subject_prefix: str = "",
                       high_window: int = 250, min_score: float = 0.0,
                       mv_desc: str = "", min_turnover: float = 0.0,
                       turnover_window: int = 20, max_turnover: float = 0.0,
                       attachments: list[tuple[str, str]] | None = None,
                       energy_support_window: int = 30, hist_window: int = 7,
                       hist_window2: int = 14) -> EmailMessage:
    """把选股结果组装成 HTML + 纯文本邮件，附带 CSV/MD。"""
    n = len(res)
    has_energy = "energy_grade" in res.columns
    has_hist = "hist7_count" in res.columns
    has_hist14 = "hist14_count" in res.columns
    hist_label = f"近{hist_window}日入选"
    hist_label14 = f"近{hist_window2}日入选"
    subject = f"{subject_prefix}爬坡选股结果 {asof}：{n} 只"
    if has_energy:
        subject += "（能量排序）"
    if min_turnover > 0 and max_turnover > 0:
        turn_label = f"近{turnover_window}日平均换手 {min_turnover:g}%–{max_turnover:g}%"
    elif min_turnover > 0:
        turn_label = f"近{turnover_window}日平均换手 >{min_turnover:g}%"
    elif max_turnover > 0:
        turn_label = f"近{turnover_window}日平均换手 ≤{max_turnover:g}%"
    else:
        turn_label = ""

    # 能量判断规则（仅 --with-energy 时写入邮件正文）
    energy_rules_plain = [
        "能量判断规则（stock_energy.py）：",
        "① MA20 环境（25 分）：价在 MA20 上方且 MA20 向上 → 偏多；下方且向下 → 偏空；其余 → 中性（分别标注\"价上但 MA20 仍向下 / MA20 向上但价跌破\"）。",
        "② MA5/MA10 短线强弱（15 分）：收盘在 MA5、MA10 上方且两线向上 → 强势（并给出连续站上天数）；跌破收不回 → 转弱；夹在中间 → 中性。",
        "③ 均线排列（15 分）：MA5>MA10>MA20 且三线向上 = 多头排列（满分）；反向 = 空头排列（0 分）；三者极差 ≤ MA20×1.5% = 粘合（7.5 分，标注\"方向待选等发散\"）。",
        "④ 日线量价（25 分）：量比 = 当日量 ÷ 前 5 日均量（不含当日）；≥1.5 放量、<0.8 缩量、<0.5 地量。当日判定区分：放量上涨 / 缩量上涨（次日需补量确认）/ 放量下跌且破短期均线（危险信号）/ 缩量回调（健康）/ 一字板单独识别；再统计近 10 日\"放量涨、缩量涨、放量跌、缩量跌\"计数 → 健康度（放量涨+缩量跌 = 能量健康；缩量涨+放量跌 = 能量虚弱）。",
        "⑤ K 线形态（10 分）：实体阳线收盘接近最高（多头主导）、长上影（抛压重）、长下影（下方承接，需次日确认）、放量长阴（跌幅≥3%且量比≥1.5，空头主导）、连续小阳缩量推升（需放量确认）、一字板等。",
        f"⑥ 回踩承接（10 分）：近 {energy_support_window} 日回踩 MA5/10/20，缩量不破并收回 = 承接有效；放量跌破且未收回 = 结构破坏。",
        "能量分 = 六项相加（0–100）；评级：≥75 强 / 60–74 偏强 / 45–59 中性 / 30–44 偏弱 / <30 弱。",
        "交叉确认封顶规则（防止\"均线强但量价背离\"仍拿高分）：量价「能量虚弱」→ 封顶 70；当日放量下跌破短期均线 → −10 且封顶 59；放量长阴 / 结构破坏 / MA20 偏空 → 封顶 44。",
    ]

    text = [
        f"CNE 数据湖爬坡选股结果（as-of {asof}）",
        "",
        f"样本 {sample:,} 只股票，四条件全部满足 {n} 只。",
        "",
        "条件漏斗：",
        f"  ① 距 {high_window} 日高点 >90%：{stats['c1']} 只",
        f"  ② 站上 MA60：{stats['c2']} 只",
        f"  ③ 反弹高点依次抬高：{stats['c3']} 只",
        f"  ④ 爬坡形态：{stats['c4']} 只",
        *([f"  ⑤ {turn_label}：{stats.get('c5', n)} 只"] if turn_label else []),
        *([f"  ⑥ 综合评分 > {min_score:g}：{stats.get('score', n)} 只"] if min_score > 0 else []),
        *([f"  {mv_desc}：{stats.get('mv', n)} 只"] if mv_desc else []),
        "",
    ]
    if n:
        text.append("入选明细（按能量评级由强到弱排序）：" if has_energy else "入选明细（按评分排序）：")
        for i, (_, r) in enumerate(res.iterrows(), 1):
            mv_txt = f"市值 {r['total_mv']:.0f} 亿  " if pd.notna(r.get("total_mv")) else ""
            tr_txt = (f"换手 {r['avg_turnover']:.1f}%(趋势 {r['turn_trend_pct']:+.1f}%/日, 分 {r['turn_score']:.0f})  "
                      if pd.notna(r.get("avg_turnover")) else "")
            en_txt = (f"能量 {r['energy_score']:.0f}分·{r['energy_grade']}  " if has_energy and pd.notna(r.get("energy_score")) else "")
            hist_txt = ((f"{hist_label} {int(r['hist7_count'])}次  " if has_hist else "")
                        + (f"{hist_label14} {int(r['hist14_count'])}次  " if has_hist14 else ""))
            text.append(
                f"{i:>2}. {r['symbol']} {r['name']}  收盘 {r['close']:.2f}  "
                f"{mv_txt}{hist_txt}距{high_window}日高点 {r['ratio_250high']:.1f}%  高于MA60 {r['close_vs_ma60']:+.1f}%  "
                f"R² {r['r2_60d']:.2f}  反弹高点 {int(r['pivot_n'])} 个  "
                f"最大回调 {r['max_pullback']:.1f}%  "
                f"多头排列{'✅' if r['ma_bull'] else '❌'}（均线分 {r['ma_score']:.0f}）  "
                f"{tr_txt}{en_txt}"
            )
    else:
        text.append("本期没有股票同时满足四个条件。")
    if has_energy:
        text += [""] + energy_rules_plain
    text += ["", "完整结果见附件。", "仅供研究参考，不构成投资建议。"]

    head_html = "".join(
        '<th style="padding:6px 10px;text-align:left;font-weight:600;'
        'white-space:nowrap;border-bottom:1px solid #d1d5db">'
        f"{h}</th>"
        for h in (["#", "代码", "名称", "收盘", "总市值(亿)"]
                  + ([hist_label] if has_hist else [])
                  + ([hist_label14] if has_hist14 else [])
                  + [f"距{high_window}日高点", "高于MA60",
                     "MA10/20/30/60", "多头排列", "均线分", "换手(20日/趋势/分)",
                     "R²(60日)", "反弹高点数", "最大回调"]
                  + (["能量分", "能量评级"] if has_energy else []))
    )
    body_html = []
    for i, (_, r) in enumerate(res.iterrows(), 1):
        mv_txt = f"{r['total_mv']:.1f}" if pd.notna(r.get("total_mv")) else "-"
        if pd.notna(r.get("avg_turnover")):
            tr_txt = f"{r['avg_turnover']:.1f}% / {r['turn_trend_pct']:+.1f}%/日 / {r['turn_score']:.0f}"
        else:
            tr_txt = "-"
        cells = [str(i), escape(str(r["symbol"])), escape(str(r["name"])),
                 f"{r['close']:.2f}", mv_txt]
        if has_hist:
            cells.append(str(int(r["hist7_count"])))
        if has_hist14:
            cells.append(str(int(r["hist14_count"])))
        cells += [f"{r['ratio_250high']:.1f}%",
                  f"{r['close_vs_ma60']:+.1f}%",
                  f"{r['ma10']:.2f}/{r['ma20']:.2f}/{r['ma30']:.2f}/{r['ma60']:.2f}",
                  ("✅" if r["ma_bull"] else "❌"), f"{r['ma_score']:.0f}",
                  tr_txt, f"{r['r2_60d']:.2f}",
                  str(int(r["pivot_n"])), f"{r['max_pullback']:.1f}%"]
        if has_energy:
            es = f"{r['energy_score']:.0f}" if pd.notna(r.get("energy_score")) else "-"
            cells += [es, str(r.get("energy_grade", "-"))]
        body_html.append("<tr>" + "".join(
            '<td style="padding:6px 10px;border-bottom:1px solid #e5e7eb;'
            f'white-space:nowrap">{c}</td>'
            for c in cells) + "</tr>")
    if not body_html:
        colsp = 14 + (2 if has_energy else 0) + (1 if has_hist else 0) + (1 if has_hist14 else 0)
        body_html.append(f'<tr><td colspan="{colsp}" style="padding:10px;color:#6b7280">'
                         "本期没有股票同时满足四个条件。</td></tr>")
    rules_html = ""
    if has_energy:
        rules_html = ('<h3 style="margin:16px 0 6px;font-size:15px">能量判断规则</h3>'
                      '<ul style="margin:4px 0 8px 18px;padding:0;font-size:12px;color:#374151;line-height:1.65">'
                      + "".join(f'<li style="margin:3px 0">{escape(x)}</li>' for x in energy_rules_plain[1:])
                      + "</ul>")
    html_body = (
        '<!doctype html><html><body style="margin:0;padding:16px;'
        "font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Arial,sans-serif;"
        'color:#111827">'
        f'<h2 style="margin:0 0 4px">爬坡选股结果 · {escape(str(asof))}</h2>'
        f'<p style="margin:0 0 12px;color:#374151">样本 {sample:,} 只，'
        f"四条件全部满足 <b>{n}</b> 只。"
        + ("（按 <b>能量评级由强到弱</b> 排序）" if has_energy else "") + "</p>"
        '<p style="margin:0 0 12px;color:#6b7280;font-size:13px">'
        f"漏斗：①距{high_window}日高点&gt;90% {stats['c1']} 只 → ②站上MA60 {stats['c2']} 只 → "
        f"③高点抬高 {stats['c3']} 只 → ④爬坡 {stats['c4']} 只"
        + (f" → ⑤{escape(turn_label)} {stats.get('c5', n)} 只" if turn_label else "")
        + (f" → ⑥评分&gt;{min_score:g} {stats.get('score', n)} 只" if min_score > 0 else "")
        + (f" → {escape(mv_desc)} {stats.get('mv', n)} 只" if mv_desc else "")
        + "</p>"
        '<table style="border-collapse:collapse;font-size:13px">'
        f"{head_html}{''.join(body_html)}</table>"
        f"{rules_html}"
        '<p style="margin:14px 0 0;color:#6b7280;font-size:12px">'
        "完整结果见附件；评分为距高点、R²、偏离 MA60、MA60 斜率与多头排列分（MA10&gt;MA20&gt;MA30&gt;MA60 "
        "完整多头 +4，相邻均线关系各 +2，满分 10）与换手趋势分（近 20 日换手率回归相对斜率×2.5，0–10）之和。"
        + ("能量分/评级来自 stock_energy 趋势能量判断（均线环境×量价×K线×回踩承接）。" if has_energy else "")
        + (f"{hist_label}=最近 {hist_window} 个交易日（含当日）被选股脚本选中的次数。" if has_hist else "")
        + (f"{hist_label14}=最近 {hist_window2} 个交易日（含当日）被选股脚本选中的次数。" if has_hist14 else "")
        + "价格为前复权收盘价，仅供研究参考，不构成投资建议。</p>"
        "</body></html>"
    )

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)
    msg.set_content("\n".join(text))
    msg.add_alternative(html_body, subtype="html")
    for path, subtype in (attachments if attachments is not None
                          else [(csv_path, "csv"), (md_path, "plain")]):
        if path and os.path.exists(path):
            with open(path, "rb") as f:
                msg.add_attachment(f.read(), maintype="text", subtype=subtype,
                                   filename=os.path.basename(path))
    return msg


def send_email(msg: EmailMessage, host: str, port: int, user: str, password: str) -> None:
    context = ssl.create_default_context()
    with smtplib.SMTP_SSL(host, port, timeout=30, context=context) as server:
        server.login(user, password)
        server.send_message(msg)


def handle_email(args, asof: str, res: pd.DataFrame, stats: dict, sample: int,
                 csv_path: str, md_path: str,
                 attachments: list[tuple[str, str]] | None = None) -> int:
    """按配置发送结果邮件；未配置凭据时给出提示但不报错。"""
    cfg = _load_mail_env(args.mail_env)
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
        sender = formataddr(("爬坡选股助手", smtp_user or "screener@163.com"))
        msg = build_result_email(asof, res, stats, sample, csv_path, md_path,
                                 sender, recipients or ["me@example.com"], subject_prefix,
                                 args.high_window, args.min_score, _mv_desc(args),
                                 args.min_turnover, args.turnover_window, args.max_turnover,
                                 attachments, getattr(args, "energy_support_window", 30), getattr(args, "hist_window", 7),
                                 getattr(args, "hist_window2", 14))
        eml_path = os.path.join(args.outdir, f"邮件预览_{asof}.eml")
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

    msg = build_result_email(asof, res, stats, sample, csv_path, md_path,
                             formataddr(("爬坡选股助手", smtp_user)),
                             recipients, subject_prefix, args.high_window, args.min_score,
                             _mv_desc(args), args.min_turnover, args.turnover_window, args.max_turnover,
                             attachments, getattr(args, "energy_support_window", 30), getattr(args, "hist_window", 7),
                             getattr(args, "hist_window2", 14))
    try:
        send_email(msg, smtp_host, smtp_port, smtp_user, smtp_pass)
    except Exception as exc:  # noqa: BLE001 - 网络/认证错误都需提示给用户
        print(f"邮件发送失败：{exc}", file=sys.stderr)
        return 1
    print(f"邮件已发送至：{', '.join(recipients)}（SMTP {smtp_host}:{smtp_port}）")
    return 0


def build_energy_ranking(con, res: pd.DataFrame, asof: str, outdir: str,
                         support_window: int = 30) -> tuple[str, str, pd.DataFrame, str]:
    """对入选股调用 stock_energy.py 计算趋势能量评分/评级：
    - 输出 能量排序 CSV/MD（按 评级→能量分→综合评分 排序）
    - 输出 能量评分构成 CSV（逐股列出六维得分与理由、评分修正、操作提示）
    返回 (排序csv, 排序md, merged_df, 能量评分构成csv)
    """
    import stock_energy as se
    dir_cn = {1: "向上", -1: "向下", 0: "走平"}

    rows = []
    detail_rows = []
    for _, r0 in res.iterrows():
        sym = r0["symbol"]
        er = None
        try:
            g = se.load_bars(con, sym, asof, 160)
            if len(g) >= 25:
                er = se.analyze_energy(g, support_window)
        except Exception as exc:  # noqa: BLE001
            print(f"  [能量] {sym} 计算失败：{exc!r}")
        if er is None:
            rows.append(dict(symbol=sym, energy_score=float("nan"), energy_grade="—",
                             energy_env="", energy_align="", energy_vp="", energy_kline="",
                             energy_support="", energy_action=""))
            detail_rows.append(dict(symbol=sym))
        else:
            sc = er["scores"]
            vc = er["vp_counts"]
            rows.append(dict(
                symbol=sym, energy_score=er["score"], energy_grade=er["grade"],
                energy_env=er["env"], energy_align=er["align"].split("（")[0],
                energy_vp=er["vp_verdict"].split("（")[0], energy_kline=er["kline_raw"],
                energy_support=er["support_state"], energy_action=er["action"]))
            detail_rows.append(dict(
                symbol=sym,
                env_score=sc["env"],
                env_reason=(f"收盘 {er['close']:.2f} {'高于' if er['close'] > er['ma20'] else '低于'} "
                            f"MA20 {er['ma20']:.2f}；MA20 {dir_cn[er['d20']]}"),
                short_score=sc["short"],
                short_reason=(f"{er['short_state']}；MA5 {er['ma5']:.2f}({dir_cn[er['d5']]}) / "
                              f"MA10 {er['ma10']:.2f}({dir_cn[er['d10']]})；{er['short_detail']}"),
                align_score=sc["align"],
                align_reason=(f"{er['align']}；MA5/10/20 = {er['ma5']:.2f}/{er['ma10']:.2f}/{er['ma20']:.2f}，"
                              f"极差 {er['spread']:.2f}%"),
                vp_score=sc["vp"],
                vp_reason=(f"{er['vp_verdict']}；今日：{er['today_vol_tag']}（量比 {er['vol_ratio']:.2f}）；"
                           f"近10日 放量涨{vc['放量涨']}/缩量涨{vc['缩量涨']}/放量跌{vc['放量跌']}/缩量跌{vc['缩量跌']}，"
                           f"健康度 {er['health_raw']:.0f}/100"),
                kline_score=sc["kline"],
                kline_reason=(f"{er['kline']}；开 {er['open']:.2f} 高 {er['high']:.2f} 低 {er['low']:.2f} "
                              f"收 {er['close']:.2f}（{er['chg_pct']:+.2f}%）"),
                support_score=sc["support"],
                support_reason=f"{er['support_state']}；{er['support_detail']}",
                adjustments="；".join(er.get("adjustments") or []) or "无",
                notes="；".join(er.get("notes") or []),
                action=er["action"],
            ))
    edf = pd.DataFrame(rows)
    merged = res.merge(edf, on="symbol", how="left")
    g_order = {"强": 5, "偏强": 4, "中性": 3, "偏弱": 2, "弱": 1}
    merged["_g"] = merged["energy_grade"].map(g_order).fillna(0)
    merged = merged.sort_values(["_g", "energy_score", "score"], ascending=False).reset_index(drop=True)

    ecols = ["symbol", "name", "close", "total_mv", "ratio_250high", "score",
             "energy_score", "energy_grade", "energy_env", "energy_align", "energy_vp",
             "energy_kline", "energy_support", "energy_action"]
    csv = os.path.join(outdir, f"选股结果_能量排序_{asof}.csv")
    merged[ecols].to_csv(csv, index=False, encoding="utf-8-sig")
    L = [f"# 选股结果 × 趋势能量排序（{asof}）", "",
         f"- 选股逻辑同 stock_screener（候选 {len(merged)} 只）；能量评级来自 stock_energy.py"
         f"（回踩承接回溯 {support_window} 日）",
         "- 排序：能量评级（强→偏强→中性→偏弱→弱）→ 能量分 → 综合评分；仅供研究参考。", "",
         "| 排名 | 代码 | 名称 | 收盘 | 总市值(亿) | 距高点 | 综合评分 | 能量分 | 能量评级 | MA20环境 | 均线排列 | 量价 | K线 | 回踩承接 |",
         "|---:|---|---|---:|---:|---:|---:|---:|---|---|---|---|---|---|"]
    for i, r in merged.iterrows():
        mv = f"{r['total_mv']:.1f}" if pd.notna(r.get("total_mv")) else "-"
        es = f"{r['energy_score']:.0f}" if pd.notna(r.get("energy_score")) else "-"
        L.append(f"| {i+1} | {r['symbol']} | {r['name']} | {r['close']:.2f} | {mv} | "
                 f"{r['ratio_250high']:.1f}% | {r['score']:.1f} | {es} | **{r['energy_grade']}** | "
                 f"{r['energy_env']} | {r['energy_align']} | {r['energy_vp']} | {r['energy_kline']} | {r['energy_support']} |")
    L += ["", "**操作提示（按能量评级）：**", ""]
    for i, r in merged.iterrows():
        L.append(f"- {r['symbol']} {r['name']}（{r['energy_grade']} {r['energy_score']:.0f} 分）：{r['energy_action']}")
    md = os.path.join(outdir, f"选股结果_能量排序_{asof}.md")
    open(md, "w", encoding="utf-8").write("\n".join(L))

    # 能量评分构成明细（单独文件：逐股六维得分 + 理由 + 修正 + 提醒 + 操作提示）
    ddf = pd.DataFrame(detail_rows).set_index("symbol")
    bc_rows = []
    for i, r in merged.iterrows():
        sym = r["symbol"]
        d0 = ddf.loc[sym] if sym in ddf.index else {}
        def gv(k):
            v = d0.get(k) if isinstance(d0, dict) else (d0[k] if k in d0.index else None)
            return v if v is not None else ""
        bc_rows.append({
            "排名": i + 1, "代码": sym, "名称": r["name"], "收盘": r["close"],
            "综合评分": round(float(r["score"]), 1),
            "能量分": round(float(r["energy_score"]), 1) if pd.notna(r.get("energy_score")) else "",
            "能量评级": r["energy_grade"],
            "①MA20环境_得分(25)": gv("env_score"), "①MA20环境_理由": gv("env_reason"),
            "②短线强弱_得分(15)": gv("short_score"), "②短线强弱_理由": gv("short_reason"),
            "③均线排列_得分(15)": gv("align_score"), "③均线排列_理由": gv("align_reason"),
            "④量价配合_得分(25)": gv("vp_score"), "④量价配合_理由": gv("vp_reason"),
            "⑤K线形态_得分(10)": gv("kline_score"), "⑤K线形态_理由": gv("kline_reason"),
            "⑥回踩承接_得分(10)": gv("support_score"), "⑥回踩承接_理由": gv("support_reason"),
            "评分修正": gv("adjustments"), "提醒": gv("notes"), "操作提示": gv("action"),
        })
    bcsv = os.path.join(outdir, f"能量评分构成_{asof}.csv")
    pd.DataFrame(bc_rows).to_csv(bcsv, index=False, encoding="utf-8-sig")
    return csv, md, merged, bcsv


def write_screener_results(con, args, email_res: pd.DataFrame, asof: str) -> str | None:
    """把当日选股结果写入 CNE 数据湖 screener_results（parquet 快照 + 视图）。

    - trade_date = 选股适用的交易日（asof 的下一个交易日，来自 trading_calendar）；sel_date = asof；
    - 列 = 最终邮件结果（--with-energy 时为能量排序含 energy_* 与 hist7_count）+ rank +
      created_at（不含当日表现列；perf_*/open_pct/chg_pct/status/perf_updated_at 由
      fetch_intraday.py 盘后回填）；
    - 快照写到 <store_dir>/screener_results/trade_date=<trade_date>.parquet（同日重跑幂等覆盖），
      再注册数据湖视图。注册读写连接前会关闭只读 con。
    返回快照路径（无结果/失败返回 None）。
    """
    if email_res is None or len(email_res) == 0:
        print("当日无选股结果，未写入 screener_results")
        return None
    try:
        nxt = con.execute(
            "select min(trade_date) from trading_calendar "
            "where trade_date > CAST(? AS DATE) and is_trading", [asof]
        ).fetchone()[0]
    except Exception as exc:  # noqa: BLE001
        print(f"查询下一交易日失败（trade_date 退回 {asof}）：{exc!r}")
        nxt = None
    if nxt is None:
        print(f"警告：trading_calendar 未找到 {asof} 之后的交易日，trade_date 退回 {asof}")
    trade_date = str(nxt)[:10] if nxt is not None else asof

    out = email_res.reset_index(drop=True).copy()
    out.insert(0, "rank", range(1, len(out) + 1))
    out.insert(0, "sel_date", asof)
    out.insert(0, "trade_date", trade_date)
    out["trade_date"] = pd.to_datetime(out["trade_date"]).dt.date
    out["sel_date"] = pd.to_datetime(out["sel_date"]).dt.date
    out["created_at"] = pd.Timestamp.now(tz="Asia/Shanghai")
    for c in SCREENER_RESULTS_COLS:
        if c not in out.columns:
            out[c] = None
    out = out[SCREENER_RESULTS_COLS]

    import fetch_intraday as fi
    try:
        path = fi.save_table_snapshot(out, args.store_dir, "screener_results", trade_date)
        print(f"当日选股结果已写入数据湖 screener_results（trade_date={trade_date}，{len(out)} 只）：{path}")
    except Exception as exc:  # noqa: BLE001
        print(f"写入 screener_results 快照失败（忽略）：{exc!r}")
        return None

    # 注册数据湖视图（需读写连接 → 先关闭只读连接；失败时 parquet 已落盘，下次 fetch_intraday 会重试）
    try:
        con.close()
    except Exception:  # noqa: BLE001
        pass
    try:
        con_rw = duckdb.connect(args.db)
        try:
            fi.ensure_lake_views(con_rw, args.store_dir, tables=("screener_results",))
        finally:
            con_rw.close()
    except Exception as exc:  # noqa: BLE001
        print(f"screener_results 视图注册失败（parquet 已保存，下次 fetch_intraday 会重试注册）：{exc!r}")
    return path


def main() -> int:
    ap = argparse.ArgumentParser(description="CNE 数据湖：爬坡选股")
    ap.add_argument("--db", default=DB_DEFAULT, help="CNEquity duckdb 路径")
    ap.add_argument("--asof", default=None, help="YYYY-MM-DD；默认数据湖最新交易日")
    ap.add_argument("--lookback", type=int, default=320, help="取多少个交易日")
    ap.add_argument("--high-window", type=int, default=120,
                    help="条件①回看多少个交易日的最高收盘（默认 120≈半年；原版 250）")
    ap.add_argument("--swing-window", type=int, default=63, help="近 3 个月交易日数")
    ap.add_argument("--min-pivots", type=int, default=2, help="至少几个反弹高点")
    ap.add_argument("--pullback", type=float, default=0.03, help="相邻高点之间最小回调幅度")
    ap.add_argument("--r2-min", type=float, default=0.30, help="爬坡回归 R² 下限（默认 0.30）")
    ap.add_argument("--r2-mode", choices=["log", "price"], default="log",
                    help="爬坡 R² 回归口径：log=近 r2-window 日收盘价取对数后线性回归（默认）；price=价格水平回归（旧版）")
    ap.add_argument("--r2-window", type=int, default=30,
                    help="爬坡回归窗口（交易日，默认 30；旧版为 60）")
    ap.add_argument("--ma60-slope-min", type=float, default=-0.3,
                    help="MA60 相对 20 日前变化率下限（%%，默认 -0.3 表示允许最多微降 0.3%%；0=必须上升旧规）")
    ap.add_argument("--c3-tolerance", type=float, default=0.01,
                    help="台阶(③)容差：后段最高收盘 ≥ 前段×(1-容差)；默认 0.01=±1%%，0=需持平或抬高")
    ap.add_argument("--c3-mode", choices=["strict", "stair"], default="stair",
                    help="条件③模式：stair=三段台阶向上+回调（默认，放宽版）；"
                         "strict=近3月所有反弹高点依次抬高（原版，较严）")
    ap.add_argument("--min-score", type=float, default=70.0,
                    help="综合评分下限（含多头排列分，严格大于该值才入选；默认 70，<=0 关闭）")
    ap.add_argument("--min-mv", type=float, default=0.0,
                    help="总市值下限（亿元）；默认 0=不启用。例：--min-mv 50 --max-mv 200")
    ap.add_argument("--max-mv", type=float, default=0.0,
                    help="总市值上限（亿元）；默认 0=不启用")
    ap.add_argument("--min-turnover", type=float, default=3.0,
                    help="近 1 月平均换手率下限（%%，严格大于；默认 3，<=0 关闭下限）")
    ap.add_argument("--max-turnover", type=float, default=0.0,
                    help="近 1 月平均换手率上限（%%，<=；默认 0=不设上限，<=0 关闭上限）")
    ap.add_argument("--turnover-window", type=int, default=20,
                    help="换手率统计窗口（交易日，默认 20≈1 个月）")
    ap.add_argument("--with-energy", action="store_true",
                    help="对入选股调用 stock_energy 计算趋势能量评分/评级，并按能量由强到弱排序另存文件")
    ap.add_argument("--energy-support-window", type=int, default=30,
                    help="能量判断的「回踩承接」回溯窗口（交易日，默认 30）")
    ap.add_argument("--history-file", default=os.path.join(
                        os.path.dirname(os.path.abspath(__file__)), "选中历史.csv"),
                    help="入选历史文件（默认脚本目录 选中历史.csv）；用于统计近 N 日入选次数")
    ap.add_argument("--hist-window", type=int, default=7, help="近 N 个交易日入选次数（默认 7，邮件列）")
    ap.add_argument("--hist-window2", type=int, default=14,
                    help="近 N 个交易日入选次数（第二个窗口，默认 14，邮件列「近14日入选」）")
    ap.add_argument("--exclude-st", action="store_true", help="排除 ST/*ST")
    ap.add_argument("--top", type=int, default=50, help="报告展示前 N 只")
    ap.add_argument("--outdir", default=".", help="输出目录")
    ap.add_argument("--store-dir", default=STORE_DEFAULT,
                    help="数据湖 parquet 存储目录（默认脚本目录 intraday_lake；screener_results 快照写入其中）")
    ap.add_argument("--email", action="store_true",
                    help="强制发送邮件；未配置凭据时报错（默认：已配置凭据时自动发送）")
    ap.add_argument("--no-email", action="store_true", help="不发送邮件")
    ap.add_argument("--email-preview", action="store_true", help="只生成 .eml 预览，不发信")
    ap.add_argument("--to", default=None, help="收件人，逗号分隔；默认 SCREENER_MAIL_TO 或发件人自己")
    ap.add_argument("--subject", default=None, help="邮件主题前缀")
    ap.add_argument("--smtp-host", default=None, help="SMTP 服务器，默认 smtp.163.com")
    ap.add_argument("--smtp-port", type=int, default=None, help="SMTP 端口，默认 465（SSL）")
    ap.add_argument("--smtp-user", default=None, help="发件 163 账号；默认 SCREENER_SMTP_USER")
    ap.add_argument("--mail-env", default=None,
                    help="KEY=VALUE 配置文件；默认查找脚本目录下 .mail.env。"
                         "密码只从文件/环境变量 SCREENER_SMTP_PASS 读取，避免出现在命令历史")
    ap.add_argument("--no-em-sync", action="store_true",
                    help="不把选股结果同步到东方财富自选股（默认在正式每日运行且配置了 .em.env 时自动同步）")
    ap.add_argument("--em-env", default=None,
                    help="东方财富自选配置（EM_MX_APIKEY=...）；默认查找脚本目录下 .em.env")
    ap.add_argument("--em-grade", default="强",
                    help="同步到东方财富自选的能量评级（默认 强；需 --with-energy）")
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
                print(f"{_today} 非交易日（休市），跳过选股与发信")
                con.close()
                return 0
        except Exception:  # noqa: BLE001
            pass
    latest = args.asof or str(con.execute("select max(trade_date) from daily_bars_adj").fetchone()[0])
    latest = str(latest)[:10]  # 统一为 YYYY-MM-DD 字符串（--asof 显式传入时也一致）
    print(f"db={args.db}\nasof={latest}")

    df = con.execute(f"""
        with d as (
          select distinct trade_date from daily_bars_adj
          where trade_date <= DATE '{latest}'
          order by trade_date desc limit {int(max(args.lookback, args.high_window + 70))}
        )
        select b.symbol, b.trade_date, b.qfq_close as close,
               b.qfq_high as high, b.qfq_low as low, b.volume
        from daily_bars_adj b join d using(trade_date)
        where b.qfq_close is not null and b.qfq_close > 0
    """).fetchdf()

    inst = con.execute(f"""
        select symbol, name from instruments
        where asset_type = 'stock'
          and coalesce(name,'') not like '%退%'
          and (delist_date is null or delist_date > DATE '{latest}')
    """).fetchdf()
    if args.exclude_st:
        inst = inst[~inst["name"].fillna("").str.upper().str.contains(r"\*?ST")]
    names = dict(zip(inst.symbol, inst.name))
    df = df[df.symbol.isin(names)]
    print(f"bars={len(df):,}  stocks={df.symbol.nunique():,}")

    # 总市值（亿元）：取估值表中 <= as-of 的最新一条 total_mv（单位：元）
    mv_df = con.execute(f"""
        select symbol, total_mv from (
          select symbol, total_mv,
                 row_number() over (partition by symbol order by trade_date desc) rn
          from valuation_metrics
          where trade_date <= DATE '{latest}'
        ) where rn = 1
    """).fetchdf()
    mv_map = dict(zip(mv_df.symbol, mv_df.total_mv))

    # 流通股本：估值表 float_mv / 当日未复权收盘价 daily_bars.close（股）
    fs_df = con.execute(f"""
        select v.symbol, v.float_mv / b.close as float_shares
        from (
          select symbol, float_mv, trade_date from (
            select symbol, float_mv, trade_date,
                   row_number() over (partition by symbol order by trade_date desc) rn
            from valuation_metrics where trade_date <= DATE '{latest}'
          ) where rn = 1
        ) v
        join daily_bars b on b.symbol = v.symbol and b.trade_date = v.trade_date
        where b.close > 0 and v.float_mv > 0
    """).fetchdf()
    fs_map = dict(zip(fs_df.symbol, fs_df.float_shares))

    rows = []
    stats = {"valid": 0, "c1": 0, "c2": 0, "c3": 0, "c4": 0, "c5": 0, "pass": 0, "piv_ge2": 0}
    tw = args.turnover_window
    for symbol, g in df.groupby("symbol", sort=False):
        g = g.sort_values("trade_date")
        if str(g["trade_date"].iloc[-1].date()) != latest:
            continue  # 停牌/无最新数据
        closes = g["close"].to_numpy(dtype=float)
        highs = g["high"].to_numpy(dtype=float)
        lows = g["low"].to_numpy(dtype=float)
        r = analyze_symbol(closes, highs, lows, args.swing_window,
                           args.min_pivots, args.pullback, args.r2_min, args.c3_mode,
                           args.high_window, args.r2_mode, args.r2_window,
                           args.ma60_slope_min, args.c3_tolerance)
        if r is None:
            continue

        # 5) 近 1 月换手率：min_turnover < avg_turnover <= max_turnover（两端 0 表示不限制）；
        #    换手逐步放大趋势计分（0-10）
        fs = fs_map.get(symbol)
        avg_turn = float("nan")
        turn_trend = float("nan")
        turn_score = 0.0
        turn_on = args.min_turnover > 0 or args.max_turnover > 0
        turn_ok = not turn_on  # 关闭条件时默认为通过
        if fs and fs > 0 and len(g) >= tw:
            vols = g["volume"].to_numpy(dtype=float)[-tw:]
            turn = vols / float(fs) * 100.0
            avg_turn = float(turn.mean())
            if avg_turn > 0:
                sl = float(np.polyfit(np.arange(tw, dtype=float), turn, 1)[0])
                turn_trend = sl / avg_turn * 100.0  # 日均放大速度（相对均值 %/日）
            else:
                turn_trend = 0.0
            if turn_on:
                ok = True
                if args.min_turnover > 0:
                    ok = ok and avg_turn > args.min_turnover
                if args.max_turnover > 0:
                    ok = ok and avg_turn <= args.max_turnover
                turn_ok = ok
            # 逐步放大趋势越高分越高：趋势斜率相对值 × 2.5，封顶 10 分；走平/下降为 0 分
            turn_score = float(np.clip(turn_trend * 2.5, 0.0, 10.0))
        r["avg_turnover"] = round(avg_turn, 2) if pd.notna(avg_turn) else float("nan")
        r["turn_trend_pct"] = round(turn_trend, 2) if pd.notna(turn_trend) else float("nan")
        r["turn_score"] = round(turn_score, 2)

        stats["valid"] += 1
        stats["c1"] += int(r["c1_90pct"])
        stats["c2"] += int(r["c2_above_ma60"])
        stats["c3"] += int(r["c3_higher_highs"])
        stats["c4"] += int(r["c4_climbing"])
        stats["c5"] += int(turn_ok)
        stats["piv_ge2"] += int(r["pivot_n"] >= args.min_pivots)
        if (r["c1_90pct"] and r["c2_above_ma60"] and r["c3_higher_highs"]
                and r["c4_climbing"] and turn_ok):
            stats["pass"] += 1
            r["symbol"] = symbol
            r["name"] = names.get(symbol, "")
            mv = mv_map.get(symbol)
            r["total_mv"] = round(float(mv) / 1e8, 2) if mv is not None and pd.notna(mv) else float("nan")
            r["last_date"] = str(g["trade_date"].iloc[-1].date())
            rows.append(r)
    print("条件命中：", stats)

    res = pd.DataFrame(rows)
    os.makedirs(args.outdir, exist_ok=True)
    asof = str(latest)
    csv_path = os.path.join(args.outdir, f"选股结果_{asof}.csv")
    md_path = os.path.join(args.outdir, f"选股结果_{asof}.md")

    if res.empty:
        print("没有股票同时满足四个条件。")
        pd.DataFrame(columns=RESULT_COLS).to_csv(csv_path, index=False, encoding="utf-8-sig")
        open(md_path, "w", encoding="utf-8").write(
            f"# CNE 数据湖选股结果（{asof}）\n\n本期没有股票同时满足四个条件。\n")
        print(f"已写：\n  {csv_path}\n  {md_path}")
        if args.no_email:
            return 0
        return handle_email(args, asof, res, stats, df.symbol.nunique(),
                            csv_path, md_path)

    # 市值筛选（默认不启用：--min-mv / --max-mv 均为 0）
    mv_desc = _mv_desc(args)
    if mv_desc:
        n_before_mv = len(res)
        if args.min_mv > 0:
            res = res[res["total_mv"] >= args.min_mv].copy()
        if args.max_mv > 0:
            res = res[res["total_mv"] <= args.max_mv].copy()
        print(f"市值筛选（{mv_desc}）：{n_before_mv} -> {len(res)} 只")
        stats["mv"] = len(res)

    # 排名：接近高点 + 趋势质量 + 均线偏离 + 多头排列评分
    res["score"] = (0.45 * res["ratio_250high"]
                    + 25 * res["r2_60d"]
                    + 15 * res["close_vs_ma60"].clip(-10, 10) / 10
                    + 10 * res["ma60_slope_20d"].clip(-5, 5) / 5
                    + res["ma_score"]
                    + res["turn_score"])
    n_before_score = len(res)
    if args.min_score > 0:
        res = res[res["score"] > args.min_score].copy()
    print(f"综合评分 > {args.min_score:g}：{len(res)} 只（评分过滤前 {n_before_score} 只）")
    stats["score"] = len(res)
    res = res.sort_values(["score", "ratio_250high", "r2_60d"], ascending=False)
    res[RESULT_COLS].to_csv(csv_path, index=False, encoding="utf-8-sig")

    top = res.head(args.top)
    conds = [
        f"最新收盘价 > 最近 {args.high_window} 个交易日最高收盘价的 90%",
        "最新收盘价 > MA60",
        ("最近 3 个月至少 2 个回调后反弹高点且依次抬高，相邻高点间至少一次 ≥3% 回调"
         if args.c3_mode == "strict" else
         f"近 3 个月分三段（各约 21 日），每段最高收盘 ≥ 前段 × (1 - {args.c3_tolerance*100:g}%)"
         "（±容差视为抬高/持平），且期间至少有一次 ≥3% 回调"),
        f"爬坡：MA20 > MA60、MA60 相对 20 日前变化率 ≥ {args.ma60_slope_min:g}%"
        f"（{'允许小幅走平/微降' if args.ma60_slope_min < 0 else '须上升'}）、"
        f"近 {args.r2_window} 日{'对数收盘价' if args.r2_mode == 'log' else '收盘价'}"
        f"回归斜率 > 0 且 R² ≥ {args.r2_min}、最新价 > MA20",
    ]
    if args.min_turnover > 0 or args.max_turnover > 0:
        if args.min_turnover > 0 and args.max_turnover > 0:
            trange = f"{args.min_turnover:g}% < 均值 ≤ {args.max_turnover:g}%"
        elif args.min_turnover > 0:
            trange = f"> {args.min_turnover:g}%"
        else:
            trange = f"≤ {args.max_turnover:g}%"
        conds.append(f"近 {args.turnover_window} 日平均换手率 {trange}"
                     "（换手率=成交量/流通股本；逐步放大趋势越高，换手分 0–10 越高）")
    if args.min_score > 0:
        conds.append(f"综合评分（含多头排列分、换手趋势分）> {args.min_score:g} 分")
    if mv_desc:
        conds.append(f"市值：{mv_desc}（估值表 total_mv）")

    L = [
        f"# CNE 数据湖选股结果（{asof}）",
        "",
        "筛选条件（全部满足）：",
        *[f"{i}. {c}；" for i, c in enumerate(conds, 1)],
        "",
        f"- 数据：CNE 数据湖 `{os.path.basename(args.db)}`，as-of **{asof}**；"
        f"样本 {df.symbol.nunique():,} 只股票。",
        f"- 符合条件：**{len(res)}** 只（展示前 {min(args.top, len(res))} 只）。",
        *([f"- 市值筛选：**{mv_desc}**。"] if mv_desc else []),
        "- 价格为前复权收盘价；结果仅供研究参考，不构成投资建议。",
        "- 评分 = 距高点×0.45 + R²×25 + 偏离 MA60（±10% 截断） + MA60 斜率（±5% 截断） + 多头排列分"
        "（MA10>MA20、MA20>MA30、MA30>MA60 各 2 分 + 完整多头排列额外 4 分，满分 10）"
        " + 换手趋势分（近 20 日换手率线性回归相对斜率 %/日 × 2.5，封顶 0–10）。",
        "",
        f"| # | 代码 | 名称 | 收盘 | 总市值(亿) | 距{args.high_window}日高点 | 高于MA60 | MA10/20/30/60 | 多头排列 | 均线分 | 换手(20日/趋势/分) | MA60 20日斜率 | {args.r2_window}日斜率%/日 | R² | 反弹高点数 | 最大回调 |",
        "|---:|---|---|---:|---:|---:|---:|---|---:|---:|---|---:|---:|---:|---:|---:|",
    ]
    for i, (_, r) in enumerate(top.iterrows(), 1):
        mv_txt = f"{r['total_mv']:.1f}" if pd.notna(r.get("total_mv")) else "-"
        if pd.notna(r.get("avg_turnover")):
            tr_txt = f"{r['avg_turnover']:.1f}% / {r['turn_trend_pct']:+.1f}%/日 / {r['turn_score']:.0f}"
        else:
            tr_txt = "-"
        L.append(f"| {i} | {r['symbol']} | {r['name']} | {r['close']:.2f} | {mv_txt} | "
                 f"{r['ratio_250high']:.1f}% | {r['close_vs_ma60']:+.1f}% | "
                 f"{r['ma10']:.2f}/{r['ma20']:.2f}/{r['ma30']:.2f}/{r['ma60']:.2f} | "
                 f"{'✅' if r['ma_bull'] else '❌'} | {r['ma_score']:.0f} | {tr_txt} | "
                 f"{r['ma60_slope_20d']:+.1f}% | {r['slope_60d_pct']:+.2f}% | "
                 f"{r['r2_60d']:.2f} | {r['pivot_n']} | {r['max_pullback']:.1f}% |")
    open(md_path, "w", encoding="utf-8").write("\n".join(L))
    print(f"\n满足条件 {len(res)} 只，已写：\n  {csv_path}\n  {md_path}")
    print(top.head(15)[["symbol", "name", "close", "ratio_250high", "r2_60d", "pivot_n"]].to_string(index=False))
    email_res, email_csv, email_md = res, csv_path, md_path
    email_attachments = None
    if args.with_energy and len(res):
        try:
            ecsv, emd, emerged, ebcsv = build_energy_ranking(con, res, asof, args.outdir,
                                                            args.energy_support_window)
            print(f"\n能量评级排序（{len(emerged)} 只）：\n  {ecsv}\n  {emd}\n  能量评分构成：{ebcsv}")
            print(emerged[["symbol", "name", "close", "score", "energy_score", "energy_grade"]].to_string(index=False))
            # 启用能量排序时，邮件正文与附件都用能量排序后的结果；
            # 附件：能量排序 CSV + 能量评分构成 CSV（不再附 md）
            email_res, email_csv, email_md = emerged, ecsv, emd
            email_attachments = [(ecsv, "csv"), (ebcsv, "csv")]
        except Exception as exc:  # noqa: BLE001
            print(f"能量评级计算失败（忽略）：{exc!r}")

    # 近 N 日入选次数（含当日）：更新选中历史 → 统计（优先 CNE screener_results，回退 选中历史.csv）
    # → 写入邮件结果 / 能量排序 CSV 附件
    try:
        hist = update_selection_history(args.history_file, asof, res)
        today_syms = set(res["symbol"].astype(str))
        cnt7 = recent_selection_counts_lake(con, asof, args.hist_window, today_syms, args.store_dir)
        src7 = "数据湖 screener_results"
        if cnt7 is None:
            cnt7 = recent_selection_counts(con, hist, asof, args.hist_window)
            src7 = "选中历史.csv 回退"
        cnt14 = recent_selection_counts_lake(con, asof, args.hist_window2, today_syms, args.store_dir)
        src14 = "数据湖 screener_results"
        if cnt14 is None:
            cnt14 = recent_selection_counts(con, hist, asof, args.hist_window2)
            src14 = "选中历史.csv 回退"
        email_res = email_res.copy()
        email_res["hist7_count"] = email_res["symbol"].map(cnt7).fillna(0).astype(int)
        email_res["hist14_count"] = email_res["symbol"].map(cnt14).fillna(0).astype(int)
        print(f"近 {args.hist_window}/{args.hist_window2} 日入选次数已计算（近{args.hist_window}日来源：{src7}；"
              f"近{args.hist_window2}日来源：{src14}；历史文件 {args.history_file} 累计 {len(hist)} 条记录）")
        if args.with_energy and email_csv and os.path.exists(email_csv):
            try:
                edf = pd.read_csv(email_csv, dtype={"symbol": str})
                edf["hist7_count"] = edf["symbol"].map(cnt7).fillna(0).astype(int)
                edf["hist14_count"] = edf["symbol"].map(cnt14).fillna(0).astype(int)
                edf.to_csv(email_csv, index=False, encoding="utf-8-sig")
            except Exception as exc:  # noqa: BLE001
                print(f"向能量排序 CSV 附加入选次数列失败（忽略）：{exc!r}")
    except Exception as exc:  # noqa: BLE001
        print(f"近 {args.hist_window}/{args.hist_window2} 日入选次数计算失败（忽略）：{exc!r}")

    # 当日选股结果写入 CNE 数据湖 screener_results（供 fetch_intraday 回填涨幅、market_sentiment 读取）
    try:
        write_screener_results(con, args, email_res, asof)
    except Exception as exc:  # noqa: BLE001
        print(f"写入 screener_results 失败（忽略）：{exc!r}")

    # 同步能量评级「强」的选股到东方财富自选（默认仅正式每日运行：未指定 --asof、非 --no-email/--email-preview）
    if args.no_em_sync:
        print("东方财富自选同步：已关闭（--no-em-sync）")
    elif args.asof is not None:
        print("东方财富自选同步：跳过（显式 --asof 回溯运行不改动自选）")
    elif args.no_email or args.email_preview:
        print("东方财富自选同步：跳过（--no-email / --email-preview 运行不改动自选）")
    elif not args.with_energy:
        print("东方财富自选同步：跳过（未启用 --with-energy，无能量评级）")
    else:
        try:
            import em_watchlist as ew
            ew.sync_from_frame(email_res, asof, grade=args.em_grade,
                               store_dir=args.store_dir, env_path=args.em_env)
        except Exception as exc:  # noqa: BLE001
            print(f"东方财富自选同步失败（忽略）：{exc!r}")

    if args.no_email:
        return 0
    return handle_email(args, asof, email_res, stats, df.symbol.nunique(), email_csv, email_md,
                        attachments=email_attachments)


if __name__ == "__main__":
    raise SystemExit(main())
