#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""东方财富自选股同步（妙想 Skills API + 本地台账）。

把每日选股结果（默认只取能量评级「强」）同步到东方财富账号的自选股：
  - 查询/增删走东方财富「妙想 Skills」自选接口（POST mkapi2.dfcfs.com）：
      get    https://mkapi2.dfcfs.com/finskillshub/api/claw/self-select/get
      manage https://mkapi2.dfcfs.com/finskillshub/api/claw/self-select/manage
    Header: apikey: <EM_MX_APIKEY>；manage 的 body 为 {"query": "自然语言指令"}。
  - 凭据：读 KEY=VALUE 配置文件（--em-env，默认脚本目录 .em.env）里的 EM_MX_APIKEY
    （也兼容环境变量 EM_MX_APIKEY / MX_APIKEY）；未配置则跳过。

自选组替换策略（官方 API 未公开分组能力，只能在默认「自选股」里按台账维护）：
  - 本地台账 <store_dir>/em_watchlist_state.json 只记录「脚本自己成功加进自选」的代码；
  - 每次同步：
      1) 删除「台账里有、但今日目标名单没有」的股票（只删台账内的，不动你手动加的自选股）；
      2) 添加「今日目标名单里有、但当前自选股里没有」的股票（已在自选里的不重复加、也不记入台账）；
  - 因此用户手动添加的自选股永远不会被本脚本删除；旁路有 `--dry-run` 可先看计划。

用法：
  python em_watchlist.py list                       # 查看当前自选股 + 本地台账
  python em_watchlist.py sync                       # 同步 screener_results 最新 trade_date 的「强」评级
  python em_watchlist.py sync --date 2026-12-25 --grade 强 --dry-run
  python em_watchlist.py add 002139 603809          # 手动加（只加不记账，不会被每日同步删除）
  python em_watchlist.py remove 002139              # 手动删（若在台账中同时移出台账）
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time

import duckdb
import pandas as pd
import requests

DB_DEFAULT = r"F:\work\ai-berkshire\data\cnequity\duckdb\cnequity.duckdb"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STORE_DEFAULT = os.path.join(SCRIPT_DIR, "intraday_lake")
EM_ENV_DEFAULT = os.path.join(SCRIPT_DIR, ".em.env")
API_BASE = "https://mkapi2.dfcfs.com/finskillshub/api/claw/self-select"
STATE_NAME = "em_watchlist_state.json"
REQ_SLEEP = 0.8


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------
def load_em_env(path: str | None = None) -> dict[str, str]:
    """读取 KEY=VALUE 形式的自选配置（.em.env）。未传 path 时查脚本目录，不存在返回空。"""
    cfg: dict[str, str] = {}
    if not path:
        path = EM_ENV_DEFAULT if os.path.exists(EM_ENV_DEFAULT) else None
    if not path:
        return cfg
    if not os.path.exists(path):
        raise SystemExit(f"找不到自选配置文件：{path}")
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.strip().strip('"').strip("'")
    return cfg


def pick_apikey(cfg: dict[str, str]) -> str:
    """优先级：环境变量 EM_MX_APIKEY / MX_APIKEY > 配置文件 EM_MX_APIKEY / MX_APIKEY。"""
    for k in ("EM_MX_APIKEY", "MX_APIKEY"):
        if os.environ.get(k):
            return os.environ[k]
    for k in ("EM_MX_APIKEY", "MX_APIKEY"):
        if cfg.get(k):
            return cfg[k]
    return ""


def code6(symbol) -> str:
    """'000001.SZ' / '000001' / 'SZ000001' → '000001'（6 位数字）。"""
    s = str(symbol or "").strip().upper()
    m = re.search(r"\d{6}", s)
    return m.group(0) if m else s


# ---------------------------------------------------------------------------
# 妙想自选接口
# ---------------------------------------------------------------------------
def _post(url: str, apikey: str, payload: dict, timeout: int = 30, retries: int = 2) -> dict:
    headers = {"apikey": apikey, "Content-Type": "application/json"}
    last_exc: Exception | None = None
    for attempt in range(retries + 1):
        try:
            r = requests.post(url, headers=headers, json=payload, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt < retries:
                time.sleep(1.2 * (attempt + 1))
    raise RuntimeError(f"请求 {url} 失败：{last_exc!r}")


def parse_watchlist(resp: dict) -> dict[str, str]:
    """从 self-select/get 响应解析 {6位代码: 名称}。"""
    data = (resp or {}).get("data") or {}
    res = ((data.get("allResults") or {}).get("result") or {})
    rows = res.get("dataList") or []
    out: dict[str, str] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        code = code6(row.get("SECURITY_CODE") or row.get("security_code") or "")
        if not re.fullmatch(r"\d{6}", code or ""):
            continue
        out[code] = str(row.get("SECURITY_SHORT_NAME") or row.get("security_short_name") or "")
    if not out and data.get("partialResults"):
        # 兜底：解析 markdown 表格 |序号|代码|名称|...
        for line in str(data["partialResults"]).splitlines():
            parts = [p.strip() for p in line.strip().strip("|").split("|")]
            if len(parts) >= 3 and re.fullmatch(r"\d{6}", parts[1] or ""):
                out[parts[1]] = parts[2]
    return out


def query_watchlist(apikey: str) -> dict[str, str]:
    """查询当前自选股，返回 {6位代码: 名称}；失败抛 RuntimeError。"""
    j = _post(f"{API_BASE}/get", apikey, {})
    if int(j.get("status", -1)) != 0 or int(j.get("code", -1)) != 0:
        raise RuntimeError(f"查询自选失败：status={j.get('status')} code={j.get('code')} "
                           f"message={j.get('message')}")
    return parse_watchlist(j)


def manage(apikey: str, query_text: str) -> tuple[bool, str]:
    """发一条自然语言自选管理指令（添加/删除）。返回 (是否成功, 返回文本/错误信息)。"""
    try:
        j = _post(f"{API_BASE}/manage", apikey, {"query": query_text})
    except Exception as exc:  # noqa: BLE001
        return False, f"请求失败：{exc!r}"
    ok = (int(j.get("status", -1)) == 0 and int(j.get("code", -1)) == 0)
    data = j.get("data")
    text = data if isinstance(data, str) else (json.dumps(data, ensure_ascii=False) if data else "")
    if ok:
        return True, text
    return False, f"status={j.get('status')} code={j.get('code')} message={j.get('message')}"


def _sleep():
    time.sleep(REQ_SLEEP)


# ---------------------------------------------------------------------------
# 本地台账 & 同步
# ---------------------------------------------------------------------------
def state_path(store_dir: str = STORE_DEFAULT) -> str:
    return os.path.join(store_dir, STATE_NAME)


def load_state(path: str) -> dict:
    st = {"symbols": [], "names": {}, "date": None, "updated_at": None}
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                raw = json.load(f) or {}
            if isinstance(raw, dict):
                st["symbols"] = sorted({code6(c) for c in (raw.get("symbols") or [])
                                        if re.fullmatch(r"\d{6}", code6(c) or "")})
                st["names"] = {code6(k): str(v) for k, v in (raw.get("names") or {}).items()}
                st["date"] = raw.get("date")
                st["updated_at"] = raw.get("updated_at")
        except Exception as exc:  # noqa: BLE001
            print(f"警告：台账 {path} 读取失败（按空台账处理）：{exc!r}")
    return st


def save_state(path: str, st: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


def _chunks(seq: list[str], n: int) -> list[list[str]]:
    n = max(1, int(n or 1))
    return [seq[i:i + n] for i in range(0, len(seq), n)]


def sync_watchlist(targets: dict[str, str], apikey: str,
                   store_dir: str = STORE_DEFAULT, date_label: str = "",
                   dry_run: bool = False, limit: int | None = None,
                   batch_size: int = 8) -> dict:
    """按台账在默认自选组里做「删旧加新」，只动台账内（脚本自己加的）股票。

    targets: {6位代码: 名称}；dry_run 只打印计划不动账号、不改台账。
    返回统计字典；查询自选失败会抛 RuntimeError（不做任何删除/添加）。
    """
    targets = {code6(k): str(v or "") for k, v in (targets or {}).items()
               if re.fullmatch(r"\d{6}", code6(k) or "")}
    sp = state_path(store_dir)
    st = load_state(sp)
    ledger = set(st["symbols"])
    existing = query_watchlist(apikey)  # 查询失败直接抛错，不进退
    target_codes = set(targets)
    to_remove = sorted(ledger - target_codes)
    to_add = sorted(target_codes - set(existing))
    if limit is not None and limit >= 0:
        to_add = to_add[:limit]

    print(f"自选同步：目标 {len(target_codes)} 只；当前自选 {len(existing)} 只；"
          f"台账 {len(ledger)} 只；计划删除 {len(to_remove)} 只、添加 {len(to_add)} 只"
          + ("（dry-run，不动账号）" if dry_run else ""))
    if to_remove:
        print("  待删除（台账内且不在今日目标）：" + "、".join(
            f"{c}{targets.get(c) or st['names'].get(c) or ''}" for c in to_remove))
    if to_add:
        print("  待添加（今日目标且当前自选没有）：" + "、".join(
            f"{c}{targets.get(c) or ''}" for c in to_add))
    skipped = sorted(target_codes & set(existing))
    if skipped:
        print(f"  已在自选股中（跳过添加，不记台账）：{len(skipped)} 只：" + "、".join(skipped))

    result = {
        "targets": len(target_codes), "existing": len(existing), "ledger_before": len(ledger),
        "to_remove": to_remove, "to_add": to_add, "skipped_existing": skipped,
        "removed": [], "added": [], "failed_remove": [], "failed_add": [],
        "dry_run": dry_run,
    }
    if dry_run:
        return result

    # 1) 删除台账里昨日有、今日没有的
    for code in to_remove:
        ok, msg = manage(apikey, f"把{code}从我的自选股列表删除")
        if ok:
            result["removed"].append(code)
            ledger.discard(code)
            st["names"].pop(code, None)
        else:
            result["failed_remove"].append(code)
            print(f"删除 {code} 失败：{msg[:200]}")
        _sleep()

    # 2) 分批添加今日新增（不在当前自选里的）
    added_syms: list[str] = []
    for chunk in _chunks(to_add, batch_size):
        q = "把" + "、".join(chunk) + "添加到我的自选股列表"
        ok, msg = manage(apikey, q)
        if ok and "添加自选" in msg:
            for c in chunk:
                added_syms.append(c)
                ledger.add(c)
                st["names"][c] = targets.get(c, "")
            _sleep()
            continue
        if ok and len(chunk) == 1 and "添加" in msg:
            c = chunk[0]
            added_syms.append(c)
            ledger.add(c)
            st["names"][c] = targets.get(c, "")
            _sleep()
            continue
        # 批量失败 → 逐只补发
        print(f"批量添加失败（{msg[:120]}），改为逐只添加 {len(chunk)} 只")
        for c in chunk:
            ok2, msg2 = manage(apikey, f"把{c}添加到我的自选股列表")
            if ok2 and "添加" in msg2:
                added_syms.append(c)
                ledger.add(c)
                st["names"][c] = targets.get(c, "")
            else:
                result["failed_add"].append(c)
                print(f"添加 {c} 失败：{msg2[:200]}")
            _sleep()

    # 3) 回查确认实际加进去的（响应文本可能含"已在自选"等），避免误记台账
    if added_syms:
        try:
            now_existing = query_watchlist(apikey)
            confirmed = [c for c in added_syms if c in now_existing]
            not_conf = [c for c in added_syms if c not in now_existing]
            if not_conf:
                print(f"警告：以下 {len(not_conf)} 只添加后回查未在自选：{not_conf}")
                for c in not_conf:
                    ledger.discard(c)
                    st["names"].pop(c, None)
                result["failed_add"].extend(not_conf)
            added_syms = confirmed
        except Exception as exc:  # noqa: BLE001
            print(f"警告：添加后回查自选失败（按接口返回为准）：{exc!r}")
    result["added"] = added_syms
    if not result["added"] and not to_add:
        result["added"] = []

    # 4) 写台账（只记脚本自己加进去的）
    st["symbols"] = sorted(ledger)
    st["names"] = {c: st["names"].get(c, targets.get(c, "")) for c in st["symbols"]}
    st["date"] = date_label or st.get("date")
    st["updated_at"] = pd.Timestamp.now(tz="Asia/Shanghai").strftime("%Y-%m-%d %H:%M:%S")
    try:
        save_state(sp, st)
        print(f"台账已更新：{sp}（{len(st['symbols'])} 只）")
    except Exception as exc:  # noqa: BLE001
        print(f"警告：台账保存失败：{exc!r}")
    print(f"同步完成：删除 {len(result['removed'])} 只、新增 {len(result['added'])} 只、"
          f"跳过已有 {len(skipped)} 只、失败 删除{len(result['failed_remove'])}/添加{len(result['failed_add'])} 只")
    return result


# ---------------------------------------------------------------------------
# 读取 screener_results 目标名单
# ---------------------------------------------------------------------------
def _screener_df(db_path: str, store_dir: str, date_str: str | None) -> tuple[str, pd.DataFrame]:
    """读取 screener_results（数据湖视图优先，回退 parquet），返回 (trade_date, df)。"""
    def _q(con, target_date):
        return con.execute(
            "select symbol, name, energy_grade from screener_results "
            "where trade_date = CAST(? AS DATE)", [str(target_date)[:10]]
        ).fetchdf()

    con = None
    try:
        con = duckdb.connect(db_path, read_only=True)
        if date_str:
            ymd = str(date_str)[:10]
        else:
            ymd = str(con.execute("select max(trade_date) from screener_results").fetchone()[0])[:10]
        df = _q(con, ymd)
        if len(df):
            return ymd, df
    except Exception as exc:  # noqa: BLE001
        print(f"读取数据湖视图 screener_results 失败，回退本地 parquet：{exc!r}")
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass

    d = os.path.join(store_dir, "screener_results")
    if not os.path.isdir(d) or not any(f.endswith(".parquet") for f in os.listdir(d)):
        raise RuntimeError(f"screener_results 不可用（视图与 {d} 均无数据）")
    glob_p = os.path.join(d, "*.parquet").replace("\\", "/")
    con = duckdb.connect()
    try:
        if date_str:
            ymd = str(date_str)[:10]
        else:
            ymd = str(con.execute(
                f"select max(trade_date) from read_parquet('{glob_p}', union_by_name = true)"
            ).fetchone()[0])[:10]
        df = con.execute(
            f"select symbol, name, energy_grade from read_parquet('{glob_p}', union_by_name = true) "
            "where trade_date = CAST(? AS DATE)", [ymd]
        ).fetchdf()
    finally:
        con.close()
    return ymd, df


def load_targets(date_str: str | None, grade: str, db_path: str = DB_DEFAULT,
                 store_dir: str = STORE_DEFAULT) -> tuple[str, dict[str, str], int]:
    """从 screener_results 取 trade_date=date 且 energy_grade=grade 的名单。
    返回 (trade_date, {6位代码: 名称}, 当日选股总数)。"""
    ymd, df = _screener_df(db_path, store_dir, date_str)
    total = len(df)
    if "energy_grade" not in df.columns:
        raise RuntimeError("screener_results 无 energy_grade 列（需 --with-energy 选股）")
    sel = df[df["energy_grade"].astype(str).fillna("") == str(grade)]
    targets: dict[str, str] = {}
    for _, r in sel.iterrows():
        c = code6(r.get("symbol"))
        if re.fullmatch(r"\d{6}", c or ""):
            targets.setdefault(c, str(r.get("name") or ""))
    return ymd, targets, total


# ---------------------------------------------------------------------------
# 供 stock_screener.py 调用
# ---------------------------------------------------------------------------
def sync_from_frame(email_res: pd.DataFrame, asof: str, grade: str = "强",
                    store_dir: str = STORE_DEFAULT, env_path: str | None = None,
                    dry_run: bool = False, limit: int | None = None,
                    batch_size: int = 8) -> dict | None:
    """把选股结果 DataFrame 中 energy_grade == grade 的股票同步到东方财富自选。
    未配置 API Key / 无评级列 / 名单为空时打印提示并返回 None（不抛异常）。"""
    try:
        cfg = load_em_env(env_path)
    except SystemExit as exc:
        print(f"自选同步跳过：{exc}")
        return None
    apikey = pick_apikey(cfg)
    if not apikey:
        print("未配置东方财富妙想 API Key（.em.env 的 EM_MX_APIKEY），跳过自选同步")
        return None
    if cfg.get("EM_WATCHLIST_GROUP"):
        print(f"提示：妙想 API 未公开分组能力，忽略 EM_WATCHLIST_GROUP="
              f"{cfg['EM_WATCHLIST_GROUP']}，按默认自选组 + 本地台账同步")
    if email_res is None or len(email_res) == 0:
        print("无选股结果，跳过自选同步")
        return None
    if "energy_grade" not in email_res.columns:
        print("选股结果没有 energy_grade 列（需 --with-energy），跳过自选同步")
        return None
    sel = email_res[email_res["energy_grade"].astype(str) == str(grade)]
    targets: dict[str, str] = {}
    for _, r in sel.iterrows():
        c = code6(r.get("symbol"))
        if re.fullmatch(r"\d{6}", c or ""):
            targets.setdefault(c, str(r.get("name") or ""))
    if not targets:
        print(f"无能量评级「{grade}」的选股，跳过自选同步（不改动自选）")
        return None
    try:
        return sync_watchlist(targets, apikey, store_dir=store_dir, date_label=str(asof),
                              dry_run=dry_run, limit=limit, batch_size=batch_size)
    except Exception as exc:  # noqa: BLE001
        print(f"东方财富自选同步失败（不影响选股与邮件）：{exc!r}")
        return None


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main() -> int:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--db", default=DB_DEFAULT, help="CNEquity duckdb 路径")
    common.add_argument("--store-dir", default=STORE_DEFAULT,
                        help="数据湖 parquet 存储目录（台账 em_watchlist_state.json 也放这里）")
    common.add_argument("--em-env", default=None,
                        help="KEY=VALUE 配置文件；默认脚本目录下 .em.env（EM_MX_APIKEY=...）")

    ap = argparse.ArgumentParser(description="东方财富自选股同步（妙想 API + 本地台账）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_list = sub.add_parser("list", parents=[common], help="查看当前自选股与本地台账")
    p_list.set_defaults(func=cmd_list)

    p_sync = sub.add_parser("sync", parents=[common], help="把 screener_results 的选股同步到自选")
    p_sync.add_argument("--date", default=None,
                        help="trade_date（YYYY-MM-DD）；默认 screener_results 最新 trade_date")
    p_sync.add_argument("--grade", default="强", help="能量评级筛选（默认 强）")
    p_sync.add_argument("--dry-run", action="store_true", help="只打印计划，不动账号/台账")
    p_sync.add_argument("--limit", type=int, default=None, help="最多添加 N 只（测试用）")
    p_sync.add_argument("--batch-size", type=int, default=8, help="批量添加每批数量（默认 8）")
    p_sync.set_defaults(func=cmd_sync)

    p_add = sub.add_parser("add", parents=[common], help="手动添加（不记台账，不会被每日同步删除）")
    p_add.add_argument("codes", nargs="+", help="6 位代码")
    p_add.set_defaults(func=cmd_add)

    p_rm = sub.add_parser("remove", parents=[common], help="手动删除（若在台账中同时移出台账）")
    p_rm.add_argument("codes", nargs="+", help="6 位代码")
    p_rm.set_defaults(func=cmd_remove)

    args = ap.parse_args()
    return int(args.func(args) or 0)


def _apikey_or_msg(args) -> str:
    try:
        cfg = load_em_env(args.em_env)
    except SystemExit as exc:
        print(exc)
        return ""
    key = pick_apikey(cfg)
    if not key:
        print("未配置东方财富妙想 API Key：请在 .em.env 写 EM_MX_APIKEY=...（或 --em-env 指定文件）")
        return ""
    return key


def cmd_list(args) -> int:
    key = _apikey_or_msg(args)
    if not key:
        return 1
    try:
        items = query_watchlist(key)
    except Exception as exc:  # noqa: BLE001
        print(f"查询自选失败：{exc}")
        return 1
    print(f"当前自选股（{len(items)} 只）：")
    for c in sorted(items):
        print(f"  {c} {items[c]}")
    sp = state_path(args.store_dir)
    st = load_state(sp)
    print(f"\n本地台账 {sp}：{len(st['symbols'])} 只"
          f"（date={st.get('date')}，updated_at={st.get('updated_at')}）")
    for c in st["symbols"]:
        print(f"  {c} {st['names'].get(c, '')}")
    return 0


def cmd_sync(args) -> int:
    key = _apikey_or_msg(args)
    if not key:
        return 1
    try:
        ymd, targets, total = load_targets(args.date, args.grade, args.db, args.store_dir)
    except Exception as exc:  # noqa: BLE001
        print(f"读取选股结果失败：{exc}")
        return 1
    print(f"screener_results trade_date={ymd}：共 {total} 只，energy_grade={args.grade} 共 {len(targets)} 只")
    if not targets:
        print(f"无 energy_grade={args.grade} 的选股，跳过同步（不改动自选）")
        return 0
    try:
        res = sync_watchlist(targets, key, store_dir=args.store_dir, date_label=ymd,
                             dry_run=args.dry_run, limit=args.limit, batch_size=args.batch_size)
    except Exception as exc:  # noqa: BLE001
        print(f"同步失败：{exc}")
        return 1
    return 1 if (res["failed_remove"] or res["failed_add"]) else 0


def cmd_add(args) -> int:
    key = _apikey_or_msg(args)
    if not key:
        return 1
    rc = 0
    for raw in args.codes:
        c = code6(raw)
        ok, msg = manage(key, f"把{c}添加到我的自选股列表")
        print(f"添加 {c}：{'成功' if ok else '失败'} — {msg[:160]}")
        if not ok:
            rc = 1
        _sleep()
    print("提示：手动 add 不写入本地台账，不会被每日同步自动删除。")
    return rc


def cmd_remove(args) -> int:
    key = _apikey_or_msg(args)
    if not key:
        return 1
    rc = 0
    sp = state_path(args.store_dir)
    st = load_state(sp)
    changed = False
    for raw in args.codes:
        c = code6(raw)
        ok, msg = manage(key, f"把{c}从我的自选股列表删除")
        print(f"删除 {c}：{'成功' if ok else '失败'} — {msg[:160]}")
        if ok:
            if c in st["symbols"]:
                st["symbols"] = [x for x in st["symbols"] if x != c]
                st["names"].pop(c, None)
                changed = True
        else:
            rc = 1
        _sleep()
    if changed:
        st["updated_at"] = pd.Timestamp.now(tz="Asia/Shanghai").strftime("%Y-%m-%d %H:%M:%S")
        save_state(sp, st)
        print(f"已同步移出本地台账：{sp}")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
