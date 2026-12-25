# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 项目概览

A 股短线情绪 / 选股工具集，6 个独立可运行的 Python 脚本 + 4 个 Windows 定时任务包装脚本。数据来自 CNEquity 数据湖（DuckDB + Parquet）与免费实时行情接口（腾讯 `qt.gtimg.cn`、东财 `push2ex`/`push2his`、新浪兜底），结果通过 163 邮件推送；选股结果还会通过东方财富妙想 Skills API 同步到东方财富自选股。

无测试、无 lint 配置、无构建步骤。依赖见 `requirements.txt`（duckdb / pandas / numpy / requests / pyarrow），Python 3.11+。

## 常用命令

```bash
pip install -r requirements.txt

# 选股（--with-energy 启用能量评级排序）
python stock_screener.py --with-energy --no-email --outdir out

# 单只/多只个股趋势能量（代码或名称，空格分隔）
python stock_energy.py 002583 300369

# 盘中情绪速报（盘中运行；同一分钟重复调用读缓存）
python opening_sentiment.py
python opening_sentiment.py --no-cache --no-email --outdir out

# 大盘情绪日报（--asof 回溯历史交易日）
python market_sentiment.py --asof 2026-12-18 --no-email

# 盘后三池 + 候选池 1m 线入库（--date 指定历史日；--force 忽略缓存）
python fetch_intraday.py
python fetch_intraday.py --date 20261218 --skip-minutes

# 邮件预览（只生成 .eml，不发信；各邮件脚本一致）
python stock_screener.py --email-preview --outdir out

# 东方财富自选同步（妙想 API，EM_MX_APIKEY 配置在脚本目录 .em.env）
python em_watchlist.py list
python em_watchlist.py sync --date 2026-12-25 --grade 强 --dry-run
python em_watchlist.py sync --date 2026-12-25 --grade 强
```

- 各脚本通用参数：`--db`、`--outdir`、`--no-email`、`--email-preview`、`--to`、`--subject`、`--smtp-*`、`--mail-env`。邮件**默认在 `.mail.env` 配好凭据时自动发送**（`--email` 强制发、`--no-email` 关闭）；`.mail.env` 从 `.mail.env.example` 复制，已 gitignore，四个脚本共用。
- Windows 定时任务包装脚本：`run_screener_daily.ps1`、`run_opening_daily.ps1`、`run_sentiment_daily.ps1`、`run_fetch_intraday_daily.ps1`。**必须保持 UTF-8 with BOM**，否则 PowerShell 5.1 按 GBK 解析中文注释会语法报错。

## 架构

### 每日流水线

| 时间 | 脚本 | 产出/消费 |
|---|---|---|
| 21:00 每日 | `fetch_intraday.py` | 抓东财涨停/炸板/跌停三池 → `limit_events`；候选池 1m 线 → `minute_bars`；回填当日 `screener_results` 选股涨幅（`perf_*`/`open_pct`/`chg_pct`/`status`） |
| 21:30 周一~周五 | `market_sentiment.py` | 消费 `limit_events` + `minute_bars` 算温度分/周期阶段/尾盘信号，并读取 `screener_results`（当日选股结果及回填涨幅）生成当日选股表现 → `情绪日报_<asof>.md`、`情绪面板_<asof>.csv` + 邮件；当日情绪面板行写入数据湖 `market_sentiment_daily` |
| 次日 07:00 周二~周六 | `stock_screener.py` | 读日线选股，`--with-energy` 时 import `stock_energy` 做能量评级排序 → `选股结果*.csv/md`、`能量评分构成_*.csv` + 邮件（附 2 个 CSV）；选股结果写入数据湖 `screener_results`（`trade_date`=下一交易日）；默认（未传 `--asof`、非 `--no-email`/`--email-preview`）再 import `em_watchlist` 把 `energy_grade == 强` 的选股同步到东方财富自选（`.em.env` 的 `EM_MX_APIKEY`；`--no-em-sync` 可关） |
| 09:32 / 09:45 / 10:00 / 10:30 / 14:30 周一~周五 | `opening_sentiment.py` | 腾讯实时快照 + 东财实时三池；读取前一晚 `情绪日报_<prev>.md` 做预案验证 → `开盘情绪_<date>_<HHMM>.md` + 邮件（主题「盘中情绪速报」）；每次速报写入数据湖 `market_sentiment_daily` 一行（`kind='open'`，`snapshot_time=HH:MM`，`open_*` 列，当日各时点均保留） |

`stock_energy.py` 既是独立 CLI，也是库：`stock_screener.build_energy_ranking` 在函数内 `import stock_energy as se`，调用 `se.load_bars` / `se.analyze_energy`。

### 数据湖与 `intraday_lake` 视图（跨脚本的坑）

- 所有脚本顶部各有自己的 `DB_DEFAULT = r"F:\work\ai-berkshire\data\cnequity\duckdb\cnequity.duckdb"`（每文件重复定义，迁移机器时 6 处都要改，或传 `--db`）。
- 数据湖里全是 parquet 视图，`limit_events` / `minute_bars` 原本是 `WHERE false` 的空占位视图，**不能 INSERT/DELETE**。`fetch_intraday.py` 的做法是：把当日数据写成 `intraday_lake/<table>/trade_date=YYYY-MM-DD.parquet` 快照（同日重跑幂等覆盖），再用 `CREATE OR REPLACE VIEW` 把湖里视图指向这些 parquet；`ensure_lake_views` 只替换占位/自己的视图，遇到其他定义会报错保护。若外部数据湖工具重建 duckdb 把视图重置回占位，下次跑 `fetch_intraday.py` 会自动重新注册。
- 因此读取方（`market_sentiment.compute_tail_signals`、`opening_sentiment`）在湖视图为空时要**回退直读本地 `intraday_lake/<table>/*.parquet`** —— 空视图不等于没有数据。
- 其余两张表同用该模式：`screener_results`（每日选股结果）——`stock_screener.py` 写 `intraday_lake/screener_results/trade_date=<下一交易日>.parquet` 并注册视图（需先关闭只读连接再开短暂读写连接），`fetch_intraday.py` 盘后回填当日涨幅列，`market_sentiment.py` 读 `trade_date = asof` 生成当日选股表现；`market_sentiment_daily`（每日市场情绪，多行/日）——`market_sentiment.py` 写 `kind='close'` 行（`snapshot_time='close'`），`opening_sentiment.py` 每次速报写 `kind='open'` 行（`snapshot_time='HH:MM'`，当日 09:32/09:45/10:00/10:30/14:30 都保留）；两方都经 `market_sentiment.upsert_sentiment_rows` 读当日 parquet 按 `(kind, snapshot_time)` 合并写回。四张表统一由 `fetch_intraday.ensure_lake_views(con, store_dir, tables=...)` 注册（`LAKE_TABLES`）。
- 涨跌停口径（主板 10%、创业板/科创板 20%、北交所 30%、主板 ST 5%，新股 10 个自然日内不计）在 `market_sentiment.limit_ratio`、`opening_sentiment.limit_pct`、`fetch_intraday.limit_ratio`（选股状态兜底推导）中各自实现，改口径需同步所有脚本。

### 重复模式（没有公共模块，改一处要改多处）

各脚本相互独立、没有共享 Python 模块，以下逻辑在每个邮件脚本里各写了一份：

- `.mail.env` 加载（`_load_mail_env` / `_pick`）与 `handle_email` / `send_email`（screener 叫 `send_email`，market_sentiment 叫 `send_email_smtp`）。
- 东方财富自选同步只在新模块 `em_watchlist.py`（`load_em_env` 与 `.mail.env` 加载同款、`sync_from_frame` 供 `stock_screener` import、台账 `<store_dir>/em_watchlist_state.json` 只记脚本自己加的代码；妙想 API 无公开分组接口 → 默认自选组按台账删旧加新，不动手动自选股）。
- Markdown → HTML 邮件转换（`market_sentiment.md_to_html` 等，按脚本各自实现，风格类似）。
- 节假日前置检查：未显式传 `--asof` / `--date` 时查 `trading_calendar.is_trading`，`False` 则打印"非交易日…跳过"并直接退出（不请求网络、不写数据、不发信）；显式指定日期时不拦截。修改跳过逻辑需与 `docs/scheduled_tasks.md` 保持一致。
- 网络请求工具（重试/指数退避/限速 `--delay`）也是各脚本自带的。

### 本地状态与运行期产物（均已 gitignore）

- `_cache_opening/`：开盘速报按分钟缓存（键 `YYYYMMDD_HHMM`），同分钟重复调用 0 请求；保留 7 天。
- `_cache_intraday/`：三池原始 JSON + 每抓完一只即落盘的分钟线 CSV（中断可续跑，`--force` 重抓）。
- `选中历史.csv`：`stock_screener.py` 每次运行写入当日入选（trade_date, symbol, name, score）；邮件「近 N 日入选」列（`hist7_count`/`hist14_count`，`--hist-window 7`/`--hist-window2 14`）现由数据湖 `screener_results` 统计，仅在该表不可用时回退此 CSV（`--history-file`）。
- `intraday_lake/em_watchlist_state.json`：东方财富自选同步台账（只存 6 位代码/名称/日期，不含凭据；`stock_screener.py` 与 `em_watchlist.py` 共用）。
- `intraday_lake/`、`logs/`、各类 `选股结果_*` / `情绪日报_*` / `开盘情绪_*` / `*.eml` 输出。

## 重要约定

- **定时任务与脚本默认值解耦**：`run_screener_daily.ps1` 用显式参数钉死选股规则（`--high-window 120 --c3-mode stair ... --min-mv 50 --max-mv 200 --with-energy`），改 `stock_screener.py` 的 CLI 默认值不会影响定时任务；改规则需同时改 `.ps1` 参数与文档。
- **本仓库是源码 + 文档副本**，实际定时任务在 `F:\work\multica\scripts` 目录下运行（缓存、`.mail.env`、`intraday_lake` 相对脚本目录）。修改脚本后要让定时任务生效，需要同步到该运行目录。
- **文档即规格**：每个脚本的阈值、权重、公式、输出列在 `docs/<脚本名>.md` 中逐条记录；`README.md` 记录脚本表、数据流图、定时任务时间表。改动阈值/默认参数/任务时间时，同步更新对应 doc 与 README（历史提交显示文档与代码同提交，文档里的时间与任务名必须和 `.ps1` / 计划任务一致）。各 doc 末尾"主要命令行参数"与"输出文件"小节需随 CLI/输出列变更一起更新。
- 免费接口限频时自动重试并降级（东财→新浪）；数据缺失在报告中显示「—」而不是抛异常。
- 输出文件名带 `<asof>` 日期且含中文；邮件主题、`.md` 报告格式在 docs 中有明确约定。
- 本机存在 `~/.codex` 与 `~/.gemini` 配置（未读取）；如需导入 Claude Code 配置，可在会话里运行 `/import`。
