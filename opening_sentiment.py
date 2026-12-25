#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""开盘情绪速报（9:25–10:30）：定基调、看承接

核心回答三个问题：
  1) 昨日涨停股 / 昨日连板股 / 最高板 的开盘溢价：整体高开还是低开？有没有核按钮（跌停开盘）？有没有超预期顶一字？
  2) 昨日涨停股今日开盘整体表现（赚钱效应先行指标）
  3) 今日盘中实时涨停/跌停/炸板家数初步对比，以及与前一晚《情绪日报》次日预判的验证

数据源：
  - 昨日名单：数据湖 limit_events（上一交易日 涨停池，含 consecutive_limits 连板数）
  - 实时快照：腾讯批量行情 qt.gtimg.cn（50 只一批，1 个请求）
  - 实时三池：东财 push2ex 涨停池/炸板池/跌停池（当日盘中实时）
  - 预案对照：本地 情绪日报_<上一交易日>.md

分钟级缓存（_cache_opening/）：
  所有网络请求按「分钟」缓存为 JSON：
    tx_quotes_YYYYMMDD_HHMM.json   腾讯快照
    em_pools_YYYYMMDD_HHMM.json    东财三池
  同一分钟内重复调用直接读缓存、不再发网络请求；--no-cache 强制重新抓取。

写入数据湖：
  每次速报写 CNE 数据湖 market_sentiment_daily 一行（kind='open'，snapshot_time='HH:MM'，open_* 列），
  与收盘情绪（kind='close'）同表按 (kind, snapshot_time) 合并；当日 09:32/09:45/10:00/10:30/14:30 各行都保留。

用法：
  python opening_sentiment.py            # 现在时点
  python opening_sentiment.py --no-cache # 忽略本分钟缓存强制刷新
  python opening_sentiment.py --outdir D:/reports
"""
from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import math
import os
import re
import sys
import time

import duckdb
import numpy as np
import pandas as pd
import requests

DB_DEFAULT = r"F:\work\ai-berkshire\data\cnequity\duckdb\cnequity.duckdb"
CACHE_DEFAULT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_cache_opening")
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STORE_DEFAULT = os.path.join(SCRIPT_DIR, "intraday_lake")
TX_URL = "https://qt.gtimg.cn/q="
EM_UT = "7eea3edcaed734bea9cbfc24409ed989"
EM_POOLS = {
    "zt": ("getTopicZTPool", "fbt:asc", "涨停池"),
    "zb": ("getTopicZBPool", "fbt:asc", "炸板池"),
    "dt": ("getTopicDTPool", "fund:asc", "跌停池"),
}
CACHE_KEEP_DAYS = 7
INDEXES = [("sh000001", "上证指数"), ("sz399001", "深证成指"), ("sz399006", "创业板指")]


# ---------------------------------------------------------------------------
def log(msg: str) -> None:
    print(f"[{dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


def minute_key() -> str:
    return dt.datetime.now().strftime("%Y%m%d_%H%M")


def to_tx(symbol: str) -> str:
    code, ex = symbol.split(".")
    return {"SH": "sh", "SZ": "sz", "BJ": "bj"}.get(ex, "sz") + code


def limit_pct(symbol: str, name: str) -> float:
    if symbol.startswith(("300", "301", "688", "689")):
        return 0.20
    if symbol.startswith(("8", "920", "4")):
        return 0.30
    return 0.05 if "ST" in str(name).upper() else 0.10


def _round2(x: float) -> float:
    return math.floor(x * 100 + 0.5) / 100.0


def _cleanup_cache(cache_dir: str, keep_days: int = CACHE_KEEP_DAYS) -> None:
    cutoff = time.time() - keep_days * 86400
    for p in glob.glob(os.path.join(cache_dir, "*.json")):
        try:
            if os.path.getmtime(p) < cutoff:
                os.remove(p)
        except OSError:
            pass


def http_get(sess: requests.Session, url: str, params: dict | None = None,
             retries: int = 3, backoff: float = 0.8, timeout: float = 10.0) -> requests.Response:
    last = None
    for a in range(retries):
        try:
            r = sess.get(url, params=params, timeout=timeout)
            r.raise_for_status()
            return r
        except Exception as exc:  # noqa: BLE001
            last = exc
            if a < retries - 1:
                time.sleep(backoff * (2 ** a))
    raise RuntimeError(f"请求失败（重试 {retries} 次）：{url} {last!r}")


# ---------------------------------------------------------------------------
# 缓存读取层：同一分钟内命中
# ---------------------------------------------------------------------------
def fetch_tx_snapshot(sess, tx_codes: list[str], cache_dir: str, mkey: str,
                      force: bool, retries: int = 3) -> tuple[dict, bool, str]:
    """腾讯批量快照；返回 (snap, 是否命中缓存, 缓存文件名)"""
    fname = f"tx_quotes_{mkey}.json"
    path = os.path.join(cache_dir, fname)
    if os.path.exists(path) and not force:
        with open(path, encoding="utf-8") as f:
            return json.load(f), True, fname
    snap: dict[str, list] = {}
    for i in range(0, len(tx_codes), 60):
        chunk = tx_codes[i:i + 60]
        r = http_get(sess, TX_URL + ",".join(chunk), retries=retries)
        r.encoding = "gbk"
        for stmt in r.text.strip().split(";"):
            stmt = stmt.strip()
            if not stmt or "=" not in stmt:
                continue
            key = stmt.split("=", 1)[0].strip()
            if key.startswith("v_"):
                key = key[2:]
            parts = stmt.split("=", 1)[1].strip().strip('"').split("~")
            if len(parts) > 40:
                snap[key] = parts
        if i + 60 < len(tx_codes):
            time.sleep(0.2)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(snap, f, ensure_ascii=False)
    return snap, False, fname


def fetch_em_pools(sess, ymd: str, cache_dir: str, mkey: str, force: bool,
                   delay: float = 0.35, retries: int = 3) -> tuple[dict, bool, str]:
    """东财当日涨停/炸板/跌停池（实时）；返回 (pools, 是否命中缓存, 缓存文件名)"""
    fname = f"em_pools_{mkey}.json"
    path = os.path.join(cache_dir, fname)
    if os.path.exists(path) and not force:
        with open(path, encoding="utf-8") as f:
            return json.load(f), True, fname
    out: dict = {}
    for key, (api, sort, label) in EM_POOLS.items():
        params = {"ut": EM_UT, "dpt": "wz.ztzt", "Pageindex": "0", "pagesize": "10000",
                  "sort": sort, "date": ymd}
        try:
            j = http_get(sess, f"https://push2ex.eastmoney.com/{api}", params, retries=retries).json()
            d = j.get("data") or {}
            out[key] = {"tc": d.get("tc"), "qdate": d.get("qdate"),
                        "pool": d.get("pool") or [], "ok": True}
        except Exception as exc:  # noqa: BLE001
            out[key] = {"tc": None, "qdate": None, "pool": [], "ok": False, "error": repr(exc)}
        time.sleep(delay)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False)
    return out, False, fname


# ---------------------------------------------------------------------------
def group_stats(sub: pd.DataFrame, label: str) -> dict:
    n = len(sub)
    if n == 0:
        return dict(label=label, n=0, open_mean=np.nan, high=0, low=0, flat=0, high_ratio=np.nan,
                    low_ratio=np.nan, yizi=0, he=0, now_mean=np.nan, red_ratio=np.nan)
    return dict(
        label=label, n=n,
        open_mean=float(sub["open_pct"].mean()),
        high=int((sub["open_pct"] > 0.0001).sum()),
        low=int((sub["open_pct"] < -0.0001).sum()),
        flat=int((sub["open_pct"].abs() <= 0.0001).sum()),
        high_ratio=float((sub["open_pct"] > 0.0001).mean() * 100),
        low_ratio=float((sub["open_pct"] < -0.0001).mean() * 100),
        yizi=int(sub["yizi"].sum()),
        he=int(sub["he"].sum()),
        now_mean=float(sub["now_pct"].mean()),
        red_ratio=float((sub["now_pct"] > 0).mean() * 100),
    )


def read_prev_plan(prev_day: str) -> dict | None:
    """读取前一晚的情绪日报，提取阶段/次日预判。"""
    p = os.path.join(SCRIPT_DIR, f"情绪日报_{prev_day}.md")
    if not os.path.exists(p):
        return None
    try:
        txt = open(p, encoding="utf-8").read()
    except OSError:
        return None
    m_stage = re.search(r"情绪周期阶段：([^（(*\n]+)", txt)
    m_out = re.search(r"\*\*次日预判：([^\n]+)", txt)
    return dict(path=p,
                stage=(m_stage.group(1).strip().rstrip("*").strip() if m_stage else "未知"),
                outlook=(m_out.group(1).strip().rstrip("*").strip() if m_out else "未知"))


# ---------------------------------------------------------------------------
# 邮件（复用 .mail.env：SCREENER_SMTP_USER/PASS/HOST/PORT、SCREENER_MAIL_TO）
# ---------------------------------------------------------------------------
def handle_email(args, target: str, report_md: str, tone_label: str) -> int:
    import market_sentiment as ms
    from email.message import EmailMessage
    from email.utils import formataddr

    cfg = ms.load_mail_env(args.mail_env)
    smtp_user = ms._pick(args.smtp_user, "SCREENER_SMTP_USER", cfg)
    smtp_pass = os.environ.get("SCREENER_SMTP_PASS") or cfg.get("SCREENER_SMTP_PASS", "")
    smtp_host = ms._pick(args.smtp_host, "SCREENER_SMTP_HOST", cfg, "smtp.163.com")
    try:
        smtp_port = int(ms._pick(args.smtp_port, "SCREENER_SMTP_PORT", cfg, "465"))
    except (TypeError, ValueError):
        smtp_port = 465
    to_raw = ms._pick(args.to, "SCREENER_MAIL_TO", cfg) or smtp_user
    recipients = [a.strip() for a in to_raw.replace(";", ",").split(",") if a.strip()]
    configured = bool(smtp_user and smtp_pass)
    hm = dt.datetime.now().strftime("%H:%M")
    subject = f"{args.subject or ''}盘中情绪速报 {target} {hm}：{tone_label}"

    def _build(sender: str):
        msg = EmailMessage()
        msg["Subject"] = subject
        msg["From"] = sender
        msg["To"] = ", ".join(recipients)
        msg.set_content(report_md)
        msg.add_alternative(ms.md_to_html(report_md), subtype="html")
        return msg

    if args.email_preview:
        sender = formataddr(("盘中情绪助手", smtp_user or "screener@163.com"))
        msg = _build(sender)
        eml = os.path.join(args.outdir, f"开盘情绪预览_{target}_{dt.datetime.now():%H%M}.eml")
        with open(eml, "wb") as f:
            f.write(msg.as_bytes())
        print(f"已生成邮件预览（未发送）：{eml}")
        return 0
    if not configured:
        if args.email:
            print("邮件发送失败：未配置 SCREENER_SMTP_USER / SCREENER_SMTP_PASS", file=sys.stderr)
            return 2
        print("提示：未配置邮箱凭据，本次不发送邮件。")
        return 0
    msg = _build(formataddr(("盘中情绪助手", smtp_user)))
    try:
        ms.send_email_smtp(msg, smtp_host, smtp_port, smtp_user, smtp_pass)
    except Exception as exc:  # noqa: BLE001
        print(f"邮件发送失败：{exc}", file=sys.stderr)
        return 1
    print(f"邮件已发送至：{', '.join(recipients)}（SMTP {smtp_host}:{smtp_port}）")
    return 0


# ---------------------------------------------------------------------------
# 写入数据湖 market_sentiment_daily（kind='open' 行，每次速报一行，保留当日各时点快照）
# ---------------------------------------------------------------------------
def write_opening_sentiment(args, target: str, now: dt.datetime, values: dict) -> str | None:
    """把本次开盘情绪速报写成数据湖 market_sentiment_daily 的一行（kind='open'，snapshot_time=HH:MM）。

    与收盘情绪（kind='close'）同表，按 (kind, snapshot_time) 合并、互不覆盖：
    同分钟重跑覆盖同键行，09:32 / 09:45 / 10:00 / 10:30 / 14:30 等不同时点各自保留。失败只告警，不影响报告/邮件。
    """
    import market_sentiment as ms
    import fetch_intraday as fi
    row = {"kind": "open", "snapshot_time": now.strftime("%H:%M"),
           "created_at": pd.Timestamp.now(tz="Asia/Shanghai")}
    row.update(values)
    try:
        path = ms.upsert_sentiment_rows([row], args.store_dir, target)
        print(f"开盘情绪已写入数据湖 market_sentiment_daily（trade_date={target}，kind=open，"
              f"snapshot_time={row['snapshot_time']}，定调={values.get('open_tone')}）：{path}")
    except Exception as exc:  # noqa: BLE001
        print(f"写入 market_sentiment_daily 失败（忽略）：{exc!r}")
        return None
    try:
        con_rw = duckdb.connect(args.db)
        try:
            fi.ensure_lake_views(con_rw, args.store_dir, tables=("market_sentiment_daily",))
        finally:
            con_rw.close()
    except Exception as exc:  # noqa: BLE001
        print(f"market_sentiment_daily 视图注册失败（parquet 已保存，下次 fetch_intraday 会重试注册）：{exc!r}")
    return path


# ---------------------------------------------------------------------------
def main() -> int:
    ap = argparse.ArgumentParser(description="开盘情绪速报（9:25–10:30）：定基调、看承接")
    ap.add_argument("--db", default=DB_DEFAULT, help="CNEquity duckdb 路径")
    ap.add_argument("--date", default=None, help="目标交易日 YYYY-MM-DD（默认今天）")
    ap.add_argument("--snapshot-time", default=None,
                    help="HH:MM；按该时点缓存回放重算（补历史开盘情绪；需配合 --date，"
                         "缓存 tx_quotes/em_pools 缺失直接退出、不联网）")
    ap.add_argument("--cache-dir", default=CACHE_DEFAULT, help="分钟级缓存目录（默认 _cache_opening）")
    ap.add_argument("--no-cache", action="store_true", help="忽略本分钟缓存，强制重新抓取（仍会写入缓存）")
    ap.add_argument("--delay", type=float, default=0.35, help="东财三池请求间隔秒")
    ap.add_argument("--retries", type=int, default=3, help="请求重试次数")
    ap.add_argument("--outdir", default=".", help="报告输出目录")
    ap.add_argument("--store-dir", default=STORE_DEFAULT,
                    help="数据湖 parquet 存储目录（默认脚本目录 intraday_lake；market_sentiment_daily 写入其中）")
    ap.add_argument("--no-file", action="store_true", help="只打印不写文件")
    ap.add_argument("--email", action="store_true",
                    help="强制发送邮件（默认：.mail.env 已配置凭据时自动发送）")
    ap.add_argument("--no-email", action="store_true", help="不发送邮件")
    ap.add_argument("--email-preview", action="store_true", help="只生成 .eml 预览，不发信")
    ap.add_argument("--to", default=None, help="收件人，逗号分隔；默认 SCREENER_MAIL_TO 或发件人自己")
    ap.add_argument("--subject", default=None, help="邮件主题前缀")
    ap.add_argument("--smtp-host", default=None, help="SMTP 服务器，默认 smtp.163.com")
    ap.add_argument("--smtp-port", type=int, default=None, help="SMTP 端口，默认 465（SSL）")
    ap.add_argument("--smtp-user", default=None, help="发件 163 账号；默认 SCREENER_SMTP_USER")
    ap.add_argument("--mail-env", default=None,
                    help="KEY=VALUE 配置文件；默认查找脚本目录下 .mail.env（与选股脚本共用）")
    args = ap.parse_args()

    now = dt.datetime.now()
    target = args.date or now.strftime("%Y-%m-%d")
    ymd = target.replace("-", "")
    replay = bool(args.snapshot_time)
    if replay:
        if not args.date:
            print("--snapshot-time 需要同时指定 --date YYYY-MM-DD")
            return 1
        if not re.fullmatch(r"\d{2}:\d{2}", args.snapshot_time):
            print(f"--snapshot-time 格式应为 HH:MM：{args.snapshot_time}")
            return 1
        try:
            snap_dt = dt.datetime.strptime(f"{target} {args.snapshot_time}", "%Y-%m-%d %H:%M")
        except ValueError:
            print(f"--snapshot-time / --date 解析失败：{args.date} {args.snapshot_time}")
            return 1
        mkey = f"{ymd}_{snap_dt.strftime('%H%M')}"
        miss = [f for f in (f"tx_quotes_{mkey}.json", f"em_pools_{mkey}.json")
                if not os.path.exists(os.path.join(args.cache_dir, f))]
        if miss:
            print(f"回放缓存缺失（{args.cache_dir}）：{', '.join(miss)}；不发起网络请求，退出")
            return 1
    else:
        snap_dt = now
        mkey = minute_key()
    force = False if replay else args.no_cache

    os.makedirs(args.cache_dir, exist_ok=True)
    _cleanup_cache(args.cache_dir)

    con = duckdb.connect(args.db, read_only=True)
    # 非交易日跳过（如周末/节假日；避免用旧快照误发"开盘"速报）
    try:
        row = con.execute(
            "select is_trading from trading_calendar where trade_date = CAST(? AS DATE)", [target]
        ).fetchone()
        if row is not None and not bool(row[0]):
            print(f"{target} 非交易日，跳过开盘情绪速报")
            con.close()
            return 0
    except Exception:  # noqa: BLE001
        pass
    # 数据湖刷新可能把 limit_events 占位视图重置为空 → 回退直接读本地 intraday_lake parquet
    le_src = "limit_events"
    try:
        _n = con.execute(
            "select count(*) from limit_events where trade_date < CAST(? AS DATE)", [target]
        ).fetchone()[0]
    except Exception:  # noqa: BLE001
        _n = 0
    if not _n:
        _pq_dir = os.path.join(args.store_dir, "limit_events")
        if os.path.isdir(_pq_dir) and any(f.endswith(".parquet") for f in os.listdir(_pq_dir)):
            _glob = os.path.join(_pq_dir, "*.parquet").replace("\\", "/")
            le_src = f"read_parquet('{_glob}', union_by_name = true)"
            log(f"limit_events 视图为空（可能被数据湖刷新重置），回退直读 parquet：{_glob}")
    prev_day = con.execute(
        f"select max(trade_date) from {le_src} where trade_date < CAST(? AS DATE)", [target]
    ).fetchone()[0]
    if prev_day is None:
        print("limit_events 中没有上一交易日数据，无法计算开盘溢价")
        return 1
    prev_day = str(prev_day)
    prev_df = con.execute(f"""
        select symbol, consecutive_limits, seal_amount, first_limit_time
        from {le_src}
        where trade_date = CAST(? AS DATE) and limit_type = '涨停'
    """, [prev_day]).fetchdf()
    if len(prev_df) == 0:
        print(f"{prev_day} 无涨停数据")
        return 1
    prev_dt_n = con.execute(f"""
        select count(*) from {le_src}
        where trade_date = CAST(? AS DATE) and limit_type = '跌停'
    """, [prev_day]).fetchone()[0]
    con.close()
    log(f"目标日={target}  上一交易日={prev_day}  昨日涨停 {len(prev_df)} 只  缓存键={mkey}")

    sess = requests.Session()
    sess.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                         "Referer": "https://quote.eastmoney.com/"})

    tx_codes = [to_tx(s) for s in prev_df["symbol"].tolist()] + [c for c, _ in INDEXES]
    try:
        snap, tx_hit, tx_file = fetch_tx_snapshot(sess, tx_codes, args.cache_dir, mkey,
                                                  force, args.retries)
    except Exception as exc:  # noqa: BLE001
        print(f"腾讯快照获取失败：{exc!r}")
        return 2
    log(f"腾讯快照 {'缓存命中' if tx_hit else '实时抓取'}：{tx_file}（{len(snap)} 条）")

    pools, em_hit, em_file = fetch_em_pools(sess, ymd, args.cache_dir, mkey, force,
                                            args.delay, args.retries)
    log(f"东财三池 {'缓存命中' if em_hit else '实时抓取'}：{em_file}")

    # ---- 昨日涨停股开盘溢价 ----
    rows = []
    quote_time = ""
    for _, q in prev_df.iterrows():
        sym = q["symbol"]
        p = snap.get(to_tx(sym))
        if not p:
            continue
        try:
            name = p[1]
            px = float(p[3]); pc = float(p[4]); op = float(p[5]); hi = float(p[33])
        except Exception:  # noqa: BLE001
            continue
        if pc <= 0 or op <= 0:
            continue
        if not quote_time and len(p) > 30:
            quote_time = p[30]
        lp = limit_pct(sym, name)
        up = _round2(pc * (1 + lp)); dn = _round2(pc * (1 - lp))
        open_pct = (op / pc - 1) * 100
        now_pct = (px / pc - 1) * 100
        yizi = abs(op - up) < 0.005 and abs(px - up) < 0.005 and abs(hi - up) < 0.005
        he = abs(op - dn) < 0.005
        lb = int(q["consecutive_limits"]) if pd.notna(q["consecutive_limits"]) else 0
        rows.append(dict(symbol=sym, name=name, lb=lb, open=op, px=px, pc=pc,
                         open_pct=open_pct, now_pct=now_pct, yizi=yizi, he=he))
    d = pd.DataFrame(rows)
    if len(d) == 0:
        print("无法解析任何昨日涨停股的实时快照")
        return 2
    max_lb = int(d["lb"].max())
    s_all = group_stats(d, "昨日涨停股（全体）")
    s_lb = group_stats(d[d["lb"] >= 2], "昨日连板股（≥2板）")
    s_mb = group_stats(d[d["lb"] == max_lb], f"昨日最高板（{max_lb} 板）")
    mb = d[d["lb"] == max_lb].sort_values("open_pct", ascending=False)

    # ---- 今日实时三池 ----
    p_zt, p_zb, p_dt = pools.get("zt", {}), pools.get("zb", {}), pools.get("dt", {})
    live_zt = p_zt.get("tc") if p_zt.get("ok") else None
    live_zb = p_zb.get("tc") if p_zb.get("ok") else None
    live_dt = p_dt.get("tc") if p_dt.get("ok") else None
    pool_ok = all(x.get("ok") for x in (p_zt, p_zb, p_dt))
    live_max_board = None
    if p_zt.get("pool"):
        try:
            live_max_board = max(int(x.get("lbc") or 0) for x in p_zt["pool"])
        except Exception:  # noqa: BLE001
            live_max_board = None

    # ---- 定调 ----
    prev_zt_n = len(d)
    cond_warm = {
        "昨日涨停开盘均值 ≥ +1.5%": s_all["open_mean"] >= 1.5,
        "高开占比 ≥ 55%": s_all["high_ratio"] >= 55,
        "核按钮（跌停开盘）= 0": s_all["he"] == 0,
        "连板股开盘均值 ≥ +2%": (s_lb["n"] == 0) or (s_lb["open_mean"] >= 2.0),
        "实时涨停 ≥ 昨日涨停×60%": (live_zt is not None) and (live_zt >= prev_zt_n * 0.6),
        "实时涨停 ≥ 2×跌停": (live_zt is not None and live_dt is not None
                               and live_zt >= max(1, 2 * live_dt)),
    }
    cond_cold = {
        "昨日涨停开盘均值 ≤ -1.0%": s_all["open_mean"] <= -1.0,
        "低开占比 ≥ 60%": s_all["low_ratio"] >= 60,
        "核按钮 ≥ 3 家": s_all["he"] >= 3,
        "连板股开盘均值为负": (s_lb["n"] > 0) and (s_lb["open_mean"] < 0),
        "最高板全部低开且未翻红": (len(mb) > 0 and bool((mb["open_pct"] < 0).all())
                                    and bool((mb["now_pct"] <= 0).all())),
        "实时涨停 < 跌停": (live_zt is not None and live_dt is not None and live_zt < live_dt),
    }
    if all(cond_warm.values()):
        tone, tone_key = "偏暖（验证修复/延续）", "warm"
    elif any(cond_cold.values()):
        tone, tone_key = "偏冷（不及预期 / 应防守）", "cold"
    else:
        tone, tone_key = "中性 / 分歧（有待盘中确认）", "neutral"

    # ---- 预案验证 ----
    plan = read_prev_plan(prev_day)
    verdict = ""
    if plan:
        st, out = plan["stage"], plan["outlook"]
        if tone_key == "warm":
            if ("修复" in out) or st in ("退潮", "分歧"):
                verdict = "超预期偏暖 / 修复验证通过"
            elif ("延续" in out) or ("发酵" in out) or ("高潮" in out):
                verdict = "符合预期（延续）"
            else:
                verdict = "偏暖，但需对照预判再确认"
        elif tone_key == "cold":
            if ("修复" in out) or ("延续" in out) or ("发酵" in out):
                verdict = "不及预期（预判修复/延续，但开盘偏冷）"
            elif ("防守" in out) or ("退潮" in out) or st == "退潮":
                verdict = "符合预期（防守）"
            else:
                verdict = "偏冷，需警惕分歧加剧"
        else:
            verdict = "中性，有待盘中进一步确认"

    # ---- 指数 ----
    idx_lines = []
    for code, nm in INDEXES:
        p = snap.get(code)
        if p and len(p) > 32:
            try:
                idx_lines.append(f"{nm} {p[3]}（{float(p[32]):+.2f}%）")
            except Exception:  # noqa: BLE001
                pass

    # ---- 报告 ----
    qt = ""
    if len(quote_time) >= 14:
        qt = f"{quote_time[0:4]}-{quote_time[4:6]}-{quote_time[6:8]} {quote_time[8:10]}:{quote_time[10:12]}:{quote_time[12:14]}"
    L = [f"# 盘中情绪速报 · {target} {snap_dt.strftime('%H:%M')}", ""]
    L.append("## 一、开盘定调")
    L.append("")
    L.append(f"- **定调：{tone}**")
    L.append(f"- 昨日涨停股开盘平均溢价 **{s_all['open_mean']:+.2f}%**，高开 {s_all['high']} / 低开 {s_all['low']} / 平开 {s_all['flat']}；"
             f"一字涨停 {s_all['yizi']} 家，核按钮 {s_all['he']} 家")
    if live_zt is not None or live_dt is not None:
        L.append(f"- 今日盘中实时：涨停 **{live_zt if live_zt is not None else '—'}** 家 / 跌停 **{live_dt if live_dt is not None else '—'}** 家"
                 + (f" / 炸板 {live_zb} 家" if live_zb is not None else "")
                 + (f"；实时最高板 {live_max_board} 板" if live_max_board else "")
                 + f"（昨日涨停 {prev_zt_n} 家）")
    hit_cond = [k for k, v in cond_warm.items() if v]
    if tone_key == "warm":
        L.append("- 偏暖依据（全部满足）：" + "；".join(hit_cond))
    elif tone_key == "cold":
        c_hit = [k for k, v in cond_cold.items() if v]
        L.append("- 偏冷依据（任一触发）：" + "；".join(c_hit))
    else:
        miss = [k for k, v in cond_warm.items() if not v]
        L.append("- 偏暖条件未满足：" + "；".join(miss))
    if plan:
        L.append(f"- **预案验证**：昨日（{prev_day}）情绪日报判定 **{plan['stage']}**，次日预判：{plan['outlook']}")
        L.append(f"  → 今日开盘对照：**{verdict}**")
    else:
        L.append("- **预案验证**：未找到昨日情绪日报文件，跳过对照")
    if idx_lines:
        L.append("- 指数：" + "；".join(idx_lines))
    L.append("")

    L.append("## 二、昨日涨停 / 连板 / 最高板 开盘溢价")
    L.append("")
    L.append("| 分组 | 只数 | 开盘均值 | 高开 | 低开 | 平开 | 高开占比 | 一字涨停 | 核按钮 | 现价均值 | 红盘率 |")
    L.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for s in (s_all, s_lb, s_mb):
        if s["n"] == 0:
            L.append(f"| {s['label']} | 0 | — | — | — | — | — | — | — | — | — |")
        else:
            L.append(f"| {s['label']} | {s['n']} | {s['open_mean']:+.2f}% | {s['high']} | {s['low']} | {s['flat']} | "
                     f"{s['high_ratio']:.0f}% | {s['yizi']} | {s['he']} | {s['now_mean']:+.2f}% | {s['red_ratio']:.0f}% |")
    L.append("")
    L.append(f"**昨日最高板（{max_lb} 板）明细**")
    L.append("")
    L.append("| 代码 | 名称 | 板数 | 今开 | 现价 | 开盘% | 现价% | 状态 |")
    L.append("|---|---|---:|---:|---:|---:|---:|---|")
    for _, x in mb.iterrows():
        st = []
        if x["yizi"]:
            st.append("一字涨停")
        if x["he"]:
            st.append("核按钮(跌停开)")
        if not st:
            st.append("高开" if x["open_pct"] > 0 else ("低开" if x["open_pct"] < 0 else "平开"))
        L.append(f"| {x['symbol']} | {x['name']} | {int(x['lb'])} | {x['open']:.2f} | {x['px']:.2f} | "
                 f"{x['open_pct']:+.2f}% | {x['now_pct']:+.2f}% | {'、'.join(st)} |")
    L.append("")

    L.append("## 三、今日盘中实时：涨停 / 跌停 / 炸板")
    L.append("")
    if pool_ok and live_zt is not None:
        L.append(f"- 实时涨停 **{live_zt}** 家、炸板 **{live_zb}** 家、跌停 **{live_dt}** 家"
                 + (f"；涨停/（涨停+炸板）= {live_zt / max(1, live_zt + live_zb) * 100:.1f}%" if live_zb is not None else "")
                 + (f"；炸板率 {live_zb / max(1, live_zt + live_zb) * 100:.1f}%" if live_zb is not None else ""))
        L.append(f"- 与昨日收盘对比：昨日涨停 {prev_zt_n} 家 → 当前 {live_zt} 家（{live_zt / prev_zt_n * 100:.0f}%）；"
                 f"昨日跌停 {prev_dt_n} 家 → 当前 {live_dt} 家")
    else:
        bad = [k for k in ("zt", "zb", "dt") if not pools.get(k, {}).get("ok")]
        L.append(f"- 实时池数据部分不可用（{bad}），仅作参考")
        if live_zt is not None:
            L.append(f"- 实时涨停 {live_zt} 家 / 跌停 {live_dt} 家 / 炸板 {live_zb} 家")
    L.append("")

    L.append("## 四、数据与缓存")
    L.append("")
    L.append(f"- 腾讯行情快照：{'缓存命中（同一分钟内复用）' if tx_hit else '本次实时抓取'} → `{os.path.join(args.cache_dir, tx_file)}`"
             + (f"；行情时间 {qt}" if qt else ""))
    L.append(f"- 东财实时三池：{'缓存命中（同一分钟内复用）' if em_hit else '本次实时抓取'} → `{os.path.join(args.cache_dir, em_file)}`"
             + (f"；池日期 qdate={p_zt.get('qdate')}" if p_zt.get("qdate") else ""))
    L.append(f"- 昨日名单：数据湖 limit_events（{prev_day} 涨停 {prev_zt_n} 只，最高 {max_lb} 板）")
    L.append("- 开盘阶段结论用于**验证昨晚预案**，盘中仍会变化，最终以收盘复盘为准；仅供研究参考。")
    L.append("")
    report = "\n".join(L)
    print("\n" + report)

    # 写入 CNE 数据湖 market_sentiment_daily（kind='open' 行；每次速报一行，保留当日各时点快照）
    try:
        idx_chg = {}
        for code, _nm in INDEXES:
            p = snap.get(code)
            try:
                idx_chg[code] = float(p[32]) if (p and len(p) > 32) else float("nan")
            except Exception:  # noqa: BLE001
                idx_chg[code] = float("nan")
        live_zb_rate = (live_zb / (live_zt + live_zb) * 100.0
                        if (live_zt is not None and live_zb is not None and (live_zt + live_zb) > 0)
                        else float("nan"))
        open_vals = {
            "open_tone": {"warm": "偏暖", "cold": "偏冷", "neutral": "中性"}[tone_key],
            "open_tone_desc": tone,
            "open_prev_trade_date": prev_day,
            "open_prev_zt_n": prev_zt_n,
            "open_prev_dt_n": int(prev_dt_n) if prev_dt_n is not None else None,
            "open_prev_max_lb": max_lb,
            "open_prev_zt_open_mean": s_all["open_mean"],
            "open_prev_zt_high": s_all["high"],
            "open_prev_zt_low": s_all["low"],
            "open_prev_zt_flat": s_all["flat"],
            "open_prev_zt_high_ratio": s_all["high_ratio"],
            "open_prev_zt_low_ratio": s_all["low_ratio"],
            "open_prev_zt_yizi": s_all["yizi"],
            "open_prev_zt_he": s_all["he"],
            "open_prev_zt_now_mean": s_all["now_mean"],
            "open_prev_zt_red_ratio": s_all["red_ratio"],
            "open_lb_n": s_lb["n"],
            "open_lb_open_mean": s_lb["open_mean"],
            "open_mb_n": s_mb["n"],
            "open_mb_open_mean": s_mb["open_mean"],
            "open_live_zt": live_zt,
            "open_live_zb": live_zb,
            "open_live_dt": live_dt,
            "open_live_zhaban_rate": live_zb_rate,
            "open_live_max_board": live_max_board,
            "open_pool_ok": bool(pool_ok),
            "open_plan_stage": plan["stage"] if plan else None,
            "open_plan_outlook": plan["outlook"] if plan else None,
            "open_verdict": verdict or None,
            "open_sh_chg": idx_chg.get("sh000001", float("nan")),
            "open_sz_chg": idx_chg.get("sz399001", float("nan")),
            "open_cyb_chg": idx_chg.get("sz399006", float("nan")),
        }
        write_opening_sentiment(args, target, snap_dt, open_vals)
    except Exception as exc:  # noqa: BLE001
        print(f"写入 market_sentiment_daily 失败（忽略）：{exc!r}")

    if not args.no_file:
        os.makedirs(args.outdir, exist_ok=True)
        path = os.path.join(args.outdir, f"开盘情绪_{target}_{snap_dt.strftime('%H%M')}.md")
        with open(path, "w", encoding="utf-8") as f:
            f.write(report)
        print(f"\n已写：{path}")
    if args.no_email:
        return 0
    tone_label = {"warm": "偏暖", "cold": "偏冷", "neutral": "中性"}[tone_key]
    return handle_email(args, target, report, tone_label)


if __name__ == "__main__":
    raise SystemExit(main())
