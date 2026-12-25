# opening_sentiment.py · 开盘情绪速报（9:25–10:30）

## 一、定位

开盘阶段的核心任务是**验证昨日情绪能否延续，以及有没有超预期或不及预期的信号**；开盘阶段的判断是**预案的验证**，不是最终结论。脚本回答三件事：

1. 高标股 / 昨日连板股 / 昨日涨停股的开盘溢价：整体高开还是低开？有没有**核按钮**（昨日涨停今日跌停开）？有没有**一字涨停**？
2. 昨日涨停股今日开盘整体表现（最直接的赚钱效应先行指标）；
3. 今日**盘中实时涨停/跌停/炸板家数**初步对比，并与前一晚《情绪日报》的次日预判对照。

## 二、数据来源

| 数据 | 来源 | 请求数/次 |
|---|---|---:|
| 昨日涨停/连板/最高板名单 | 数据湖 `limit_events`（`trade_date < 目标日` 的最近交易日，`limit_type='涨停'`，含 `consecutive_limits` 连板数） | 0（本地） |
| 昨日涨停 50 只 + 三大指数实时快照 | 腾讯批量行情 `qt.gtimg.cn/q=…`（每批 60 个代码；字段：名称、现价、昨收、今开、涨跌幅、最高、最低、时间） | 1 |
| 今日实时涨停池 / 炸板池 / 跌停池 | 东财 `push2ex.eastmoney.com`：`getTopicZTPool` / `getTopicZBPool` / `getTopicDTPool`（`sort` 分别 `fbt:asc` / `fbt:asc` / `fund:asc`，`date=今天YYYYMMDD`；返回 `tc` 家数与 `pool` 明细） | 3 |

- 涨跌停价按板块规则计算（主板 10%、创业板/科创板 20%、北交所 30%、主板 ST 5%）。
- **核按钮**：今开 == 跌停价；**一字涨停**：今开 == 现价 == 最高 == 涨停价。
- **开盘溢价** = (今开 ÷ 昨收 − 1) × 100%；**现价涨幅** = (现价 ÷ 昨收 − 1) × 100%。

## 三、指标与输出表

**表格一：昨日涨停 / 连板 / 最高板 开盘溢价**（三组：全体、连板 ≥2 板、最高板）
- 只数、开盘均值、高开/低开/平开家数、高开占比、低开占比、一字涨停数、核按钮数、现价均值、红盘率；
- **昨日最高板明细**：代码、名称、板数、今开、现价、开盘%、现价%、状态（一字涨停 / 核按钮 / 高开 / 低开 / 平开）。

**表格二：今日盘中实时涨跌停**
- 实时涨停、炸板、跌停家数（东财池 `tc`）、炸板率、实时最高板（涨停池 `lbc` 最大值）、与昨日收盘（涨停数/跌停数来自 `limit_events`）的对比。

**其他**：
- 三大指数（上证指数 / 深证成指 / 创业板指）现价与涨跌幅；
- 快照时间、缓存命中情况、池日期 `qdate`。

## 四、开盘定调规则

- **偏暖（验证修复/延续）**：以下全部满足
  - 昨日涨停开盘均值 ≥ +1.5%；
  - 高开占比 ≥ 55%；
  - 核按钮（跌停开盘）= 0；
  - 连板股开盘均值 ≥ +2%（若无连板则视为满足）；
  - 实时涨停 ≥ 昨日涨停 × 60%；
  - 实时涨停 ≥ 2 × 实时跌停。
- **偏冷（不及预期 / 应防守）**：以下任一触发
  - 昨日涨停开盘均值 ≤ −1.0%；
  - 低开占比 ≥ 60%；
  - 核按钮 ≥ 3 家；
  - 连板股开盘均值为负；
  - 最高板全部低开且现价未翻红；
  - 实时涨停 < 实时跌停。
- 其余 → **中性 / 分歧**（同时列出未满足的偏暖条件）。

## 五、预案验证

读取本地 `情绪日报_<上一交易日>.md`（由 `market_sentiment.py` 生成）：
- 提取"情绪周期阶段"与"**次日预判：**…"文本；
- 对照今日定调：
  - 偏暖 + 昨晚预判"修复"或阶段为退潮/分歧 → **超预期偏暖 / 修复验证通过**；
  - 偏暖 + 昨晚预判"延续/发酵/高潮" → **符合预期（延续）**；
  - 偏冷 + 昨晚预判"修复/延续/发酵" → **不及预期**；
  - 偏冷 + 昨晚预判"防守/退潮"或阶段退潮 → **符合预期（防守）**；
  - 中性 → 有待盘中进一步确认。

## 六、分钟级缓存（`_cache_opening/`）

- 所有网络请求按**分钟**缓存为 JSON，缓存键 = 当前分钟 `YYYYMMDD_HHMM`：
  - `tx_quotes_YYYYMMDD_HHMM.json`：腾讯快照（解析后的字段数组，键为 `sh600000` 之类）
  - `em_pools_YYYYMMDD_HHMM.json`：东财三池（`zt/zb/dt` 的 `tc`、`qdate`、`pool`）
- **同一分钟内重复调用直接读缓存**，不再发网络请求（日志打印 `缓存命中`）；`--no-cache` 强制重新抓取（仍写入当前分钟文件）。
- 缓存文件保留 7 天自动清理（`CACHE_KEEP_DAYS`）。
- 实测：同一分钟首次 4 个请求（腾讯 1 + 东财 3），重复调用 0 请求。

## 七、非交易日与异常处理

- 容错：若数据湖刷新把 `limit_events` / `minute_bars` 占位视图重置为空，脚本自动回退直读本地 `intraday_lake/<table>/*.parquet`，无需人工干预。

- 交易时段外 / 非交易日：脚本开头查 `trading_calendar.is_trading`，为 `False` 时打印"非交易日，跳过开盘情绪速报"并退出（不抓数、不发信）。
- 东财三池任一请求失败：重试 3 次（指数退避）后该池标记 `ok=False`，报告显示"—/部分不可用"，不阻塞其余部分；腾讯快照失败则退出码 2。
- 请求限速：东财三池之间 `--delay 0.35` 秒，腾讯批量一次 60 只。

## 八、写入数据湖 `market_sentiment_daily`（`open_*` 行）

每次运行把本次开盘情绪速报写入数据湖 `market_sentiment_daily` 一行（`kind='open'`，`snapshot_time` = 本次运行时间 `HH:MM`），与收盘情绪（`kind='close'`，`market_sentiment.py` 写入）同表：

- 行键 `(trade_date, kind, snapshot_time)`：当日 09:32 / 09:45 / 10:00 / 10:30 / 14:30 每次速报各占一行、**全部保留**；同一分钟重跑覆盖同键行；收盘行不受影响。合并由 `market_sentiment.upsert_sentiment_rows` 完成（读当日 parquet → 按行键去重 → 写回 `intraday_lake/market_sentiment_daily/trade_date=<date>.parquet`，`--store-dir` 可改）；
- 视图注册：写完快照后开短暂读写连接 `fetch_intraday.ensure_lake_views(..., tables=("market_sentiment_daily",))`（失败只告警，parquet 已落盘）；
- `open_*` 列：`open_tone`（偏暖/偏冷/中性）、`open_tone_desc`（完整定调）、`open_prev_trade_date`、`open_prev_zt_n`、`open_prev_dt_n`、`open_prev_max_lb`、`open_prev_zt_open_mean`、`open_prev_zt_high`、`open_prev_zt_low`、`open_prev_zt_flat`、`open_prev_zt_high_ratio`、`open_prev_zt_low_ratio`、`open_prev_zt_yizi`、`open_prev_zt_he`、`open_prev_zt_now_mean`、`open_prev_zt_red_ratio`、`open_lb_n`、`open_lb_open_mean`、`open_mb_n`、`open_mb_open_mean`、`open_live_zt`、`open_live_zb`、`open_live_dt`、`open_live_zhaban_rate`、`open_live_max_board`、`open_pool_ok`、`open_plan_stage`、`open_plan_outlook`、`open_verdict`、`open_sh_chg`、`open_sz_chg`、`open_cyb_chg`；缺失（池不可用 / 无连板 / 无昨日日报 / 指数缺失）为 NULL；
- 写入失败只打印告警，不影响报告与邮件；`--no-file` 时也写表。

## 九、用法与定时任务

```bash
python opening_sentiment.py                # 现在时点（缓存键=当前分钟）
python opening_sentiment.py --no-cache     # 忽略本分钟缓存强制刷新
python opening_sentiment.py --no-email --outdir reports
python opening_sentiment.py --email-preview --outdir reports   # 只生成 .eml 预览
```

- 主要参数：`--db`、`--date`、`--snapshot-time HH:MM`、`--cache-dir`、`--no-cache`、`--delay 0.35`、`--retries 3`、`--outdir`、`--store-dir`、`--no-file`，以及邮件参数（`--email/--no-email/--email-preview/--to/--subject/--smtp-*/--mail-env`）。
- 缓存回放补历史：`--snapshot-time HH:MM` 需配合 `--date YYYY-MM-DD`，脚本按 `tx_quotes_<YYYYMMDD>_<HHMM>.json` / `em_pools_<YYYYMMDD>_<HHMM>.json` 读取该时点缓存重算（不联网，忽略 `--no-cache`）；缓存任一缺失即打印错误并退出（码 1）。报告时间标签、`snapshot_time` 与文件名用该时点（`开盘情绪_<date>_<HHMM>.md`），用于补写历史 `market_sentiment_daily` 的 `kind='open'` 行（如 `python opening_sentiment.py --date 2026-12-23 --snapshot-time 09:45 --no-file --no-email`）。缓存文件保留 7 天，更早的时点无法回放。
- 输出：`开盘情绪_<date>_<HHMM>.md`（+ 终端打印）；数据湖 `market_sentiment_daily` 的 `kind='open'` 行（见第八节）。
- 邮件：主题 `盘中情绪速报 <date> <HH:MM>：偏暖|偏冷|中性`（发件人显示名「盘中情绪助手」，正文标题同为 `盘中情绪速报`）；正文为报告的 Markdown→HTML + 纯文本（无附件）；默认 `.mail.env` 有凭据就自动发送。
- 定时任务 `OpeningSentimentDaily`：`run_opening_daily.ps1` → `py opening_sentiment.py`；**每周一~周五 09:32 / 09:45 / 10:00 / 10:30 / 14:30** 五个触发器（去掉周六、周日），法定节假日自动跳过。
