# market_sentiment.py · 大盘短线情绪日报

## 一、目标

基于广发证券短线情绪指标体系（成交额 / 涨停家数 / 连板高度 / 跌停家数 / 昨日涨停溢价 / 晋级率），对收盘后最终定格的盘面数据做定量打分，判断**情绪周期阶段**（启动 / 发酵 / 高潮 / 分歧 / 退潮），输出次日预案，并尽量接入尾盘分时信号。

## 二、数据来源与关键口径

- 行情：`daily_bars`（未复权：open/high/low/close/pre_close/amount）+ `daily_bars_adj`（前复权收盘价，用于连板与溢价计算）+ `instruments`（名称、list_date、asset_type）+ `trading_calendar`。
- **涨停/跌停自行推导**（数据湖 `limit_events` 在 21:00 fetch_intraday 之前可能为空）：
  - 按板块计算涨跌停价：主板 10%、创业板/科创板（300/301/688/689）20%、北交所（8/920/4）30%、主板 ST 5%；涨跌停价 = round(pre_close × (1±pct), 2)（四舍五入到分）；
  - 收盘价等于涨停价 → 涨停；等于跌停价 → 跌停；最高价触及涨停价但收盘未封 → 炸板；
  - 上市 10 个自然日内的新股不计涨跌停；pre_close 缺失时用上一交易日 close 兜底。
- 大面股：日内最高价 → 收盘回撤 ≥10% 的非涨停个股。
- 成交额：当日全市场 `daily_bars.amount` 合计（万亿）；个别日期缺失（合计 <0.3 万亿）视为 NaN 显示「—」。
- 连板：连续涨停天数（streak）；连板高度 = 当日涨停股中最大连续涨停天数。

## 三、核心指标

| 指标 | 说明 |
|---|---|
| 成交额 | 万亿元；判定 1.2–1.5 万亿以上为达标、<1.0 万亿萎缩 |
| 涨停家数 | 60–90 家以上活跃；>90 过热/高潮；<30 冰点 |
| 连板高度 | ≥5 板活跃；4 板偏低；≤3 板压制 |
| 跌停家数 | ≤10 正常；11–20 警惕；>20 扩散 |
| 昨日涨停今日平均涨幅（近似"连板指数"） | 昨日涨停股今日涨跌幅均值；含中位数与胜率；另统计昨日连板股（≥2 板）今日平均涨幅 |
| 晋级率梯队 | 昨日涨停 → 今日再涨停比例（总晋级率）；按昨日连板数分组：1进2、2进3、3进4… |
| 连板分布 / 今日高标 | 当日涨停股按 streak 分布，列出最高板梯队 |
| 涨跌家数、中位涨幅 | 情绪广度辅助 |

## 四、情绪温度分（0–100）

```
score = 15% × 成交额分        # np.interp(0.7,1.0,1.2,1.5,1.8 → 0,30,70,95,100)
      + 20% × 涨停家数分      # 15,30,60,90,120 → 0,25,75,92,100
      + 15% × 连板高度分      # 1,2,3,4,5,7,10 → 0,15,35,55,80,95,100
      + 15% × 跌停反向分      # 0,5,10,15,20,30,50 → 100,90,80,55,25,5,0
      + 20% × 昨日涨停溢价分  # -4,-1,0,1,3,5,8 → 0,15,30,50,80,95,100
      + 15% × 晋级率分(相对近10日中枢)  # promo/base: 0.4,0.7,1.0,1.3,1.6 → 10,40,65,85,100
风险扣分：炸板率 ≥45% −8（≥35% −4）；大面股 ≥30 −8（≥15 −4）
```
最终截断 0–100。

## 五、情绪周期阶段判定（规则）

按顺序判断，命中即停：

1. **退潮**：跌停 ≥20 家；或 昨日涨停溢价 ≤ −2%；或（涨停 <25 家 且 溢价 <0）。
2. **高潮**：涨停 ≥90 且 连板高度 ≥5 且 溢价 ≥3% 且 跌停 ≤10 且 炸板率 <35%。
3. **发酵**：涨停 ≥60 且 高度 ≥4 且 溢价 ≥2% 且 跌停 ≤10 且 炸板率 <35% 且 晋级率 ≥ 中枢×0.9。
4. **分歧**：炸板率 ≥38%；或 大面股 ≥15；或（涨停 ≥50 且 溢价 <1%）；或 高度从昨日 ≥4 板下降到今日；或 涨停 ≥90 但未达高潮。
5. **启动**：涨停较昨日回升 ≥15%（且 ≥30 家）；或 涨停 ≥30 且 溢价 ≥0 且 炸板率 <35% 且 高度 ≤4。
6. 兜底按温度分：≥65 发酵 / ≤30 退潮 / 其余分歧。

同时计算"昨日判定"用于展示阶段迁移（如 退潮 → 分歧）。

## 六、尾盘分时信号（可选，自动启用）

> 容错：若 `minute_bars` / `limit_events` 视图被数据湖刷新重置为空，`compute_tail_signals` 会自动回退直读本地 `intraday_lake/<table>/*.parquet`。

当 `minute_bars` 当日有 1 分钟数据时（`--intraday auto` 默认；`off` 关闭），读取 `minute_bars`（1m）+ `limit_events`（封板资金/首封时间/开板次数）计算尾盘 14:30–15:00 信号：

- **14:30 封板家数 → 收盘封板家数**；
- **尾盘炸板**：14:30 前封板、14:30 后收盘跌破涨停价 → 区分**回封 / 未回封**；尾盘回封率；尾盘触板回落家数；
- **尾盘炸板率** = 尾盘炸板 ÷ 当日曾涨停（`limit_events` 涨停+炸板家数）；
- **昨日最高板今日去向**：继续封板 / 炸板未回封 / 尾盘炸板后回封（附 14:30 后涨跌幅）；
- **封板资金 Top**（`limit_events.seal_amount` 亿元、首封/末封时间、开板次数、14:30 后封板占比）；
- 解读：尾盘炸板率 ≥20% 或未回封 ≥1 → 提示次日防分歧；回封率 ≥50%（且炸板 ≥2）→ 尾盘承接较强偏修复。
- 无分钟数据时自动退回日线代理（炸板率、大面股、昨日最高板去向）。日线不完整时用 `limit_events` 的涨停/炸板状态 + 分钟线最高价近似涨停价兜底。

## 七、当日选股表现

读取 CNE 数据湖 `screener_results` 表中 `trade_date = asof` 的当日选股结果（由 07:00 `stock_screener.py` 写入、21:00 `fetch_intraday.py` 回填当日涨幅），统计**全部入选个股当日（asof）的涨跌情况**：

- **读取**：先查数据湖视图 `screener_results`；为空或视图不存在（数据湖重建重置）时回退直读 `intraday_lake/screener_results/*.parquet`；无当日记录时该节显示「CNE 数据湖 screener_results 无 <asof> 选股结果（或未入库），本项跳过」。
- **表现字段**：优先用表中已回填的 `open_pct / chg_pct / perf_close / status`；未回填（为空）的行用当日 `daily_bars` 兜底计算（开/收/昨收、涨停/跌停/炸板状态）。
- **逐股**：代码、名称、近7日入选 / 近14日入选（直接取 `screener_results` 行的 `hist7_count` / `hist14_count`，由 `stock_screener.py` 写入；旧行缺列显示「—」）、能量评级/能量分（无能量评级时显示综合评分）、今开涨幅 `(今开 ÷ 昨收 − 1)×100%`、今日涨跌幅 `(收盘 ÷ 昨收 − 1)×100%`、收盘价、状态（涨停 / 跌停 / 炸板 / —）；当日停牌或无行情的个股标记「停牌/无数据」，不计入统计。
- **汇总**：上涨 / 下跌 / 平盘家数与上涨占比、平均与中位涨跌幅、涨停/跌停家数、最强/最弱个股、高开/低开家数；并与全市场中位涨跌幅对比给出超额（pct）。

## 八、次日预案

按阶段输出：预判（修复/延续/分歧加剧/退潮延续）、观察重点（具体阈值）、操作策略（仓位建议 0–5 成与做法）。例：
- 分歧：降仓防守（≤2–3 成），看最高标回封/跳水、涨停能否回 60+、溢价能否转正、跌停 ≤10；
- 退潮：防守为主（0–1 成或空仓），等冰点后涨停回升+高度重建+溢价转正；
- 发酵：可正常参与（3–5 成），聚焦主线核心与强势连板。

## 九、输出与邮件

- `情绪日报_<asof>.md`：核心结论 + 六维仪表盘（今日/昨日/阈值/判定）+ 全日数据汇总 + 晋级率梯队 + 周期阶段判断 + 尾盘信号 + 当日选股表现 + 次日预案 + 近 10 日情绪面板 + 口径说明。
- `情绪面板_<asof>.csv`：近 15 日面板（date、amount_trillion、zt_count、dt_count、zhaban_count、zhaban_rate、big_mian、max_board、lianban_count、premium_pct、premium_win_pct、promotion_pct、up_count、down_count、median_chg_pct、score、stage、tail_available、tail_zhaban_rate、tail_reseal_rate）。
- 邮件：主题 `大盘情绪日报 <asof>：<阶段>（温度 N）`；HTML（Markdown 自动转表格）+ 纯文本；附件 `情绪日报_<asof>.md` + `情绪面板_<asof>.csv`；复用 `.mail.env`。
- 数据湖：`market_sentiment_daily` 表写入当日收盘情绪行（见第十节）。

## 十、写入数据湖 `market_sentiment_daily`（每日市场情绪入库，多行/日）

市场情绪统一存放在 `market_sentiment_daily`（沿用 `limit_events` 的 parquet 快照 + 视图方案），**每日多行**，与开盘情绪（`opening_sentiment.py`）同表：

- 行键 `(trade_date, kind, snapshot_time)`：
  - `kind='open'`：每次盘中速报一行，`snapshot_time='HH:MM'`（运行时间），当日 09:32 / 09:45 / 10:00 / 10:30 / 14:30 各行**全部保留**（同一分钟重跑覆盖同键行），带 `open_*` 列（见 [opening_sentiment.md](opening_sentiment.md)）；由 `opening_sentiment.py` 写入；
  - `kind='close'`：本脚本每日一行，`snapshot_time='close'`，带下列收盘列。
- 快照：`intraday_lake/market_sentiment_daily/trade_date=YYYY-MM-DD.parquet`（`--store-dir` 可改）；
- 视图：`CREATE OR REPLACE VIEW market_sentiment_daily AS SELECT * FROM read_parquet('<store>/market_sentiment_daily/*.parquet', union_by_name = true)`（由 `fetch_intraday.ensure_lake_views` 注册；两个写入脚本写完快照后各开短暂读写连接注册，失败只告警，下次 `fetch_intraday` 会重试注册）；
- 合并写入：`upsert_sentiment_rows(rows, store_dir, iso)`（本文件）读已有当日快照 → 按 `(kind, snapshot_time)` 去重（新行覆盖旧行、其它行保留）→ 补齐全列并按 `SENTIMENT_TABLE_DTYPES` 统一类型写回；写入顺序无关（先开后收 / 先收后开均可）。旧格式单行快照（无 `kind/snapshot_time` 列）读取时视作收盘行（`kind='close'`, `snapshot_time='close'`）；
- 公共列：`trade_date, kind, snapshot_time, created_at`；
- 收盘列（同 `情绪面板_<asof>.csv`，`date` → `trade_date`）：`amount_trillion, zt_count, dt_count, zhaban_count, zhaban_rate, big_mian, max_board, lianban_count, premium_pct, premium_win_pct, promotion_pct, up_count, down_count, median_chg_pct, score, stage, tail_available, tail_zhaban_rate, tail_reseal_rate`；
- 开盘列 `open_*` 共 32 个（列表见 opening_sentiment.md）；开盘行收盘列为 NULL，收盘行 `open_*` 列为 NULL；
- `--asof` 回溯历史时写出该历史日的 close 行（可补历史），近 15 日面板仍以 `情绪面板_<asof>.csv` 输出。

## 十一、命令行与定时任务

- 参数：`--db`、`--asof`、`--days 45`、`--outdir`、`--store-dir`、`--intraday auto|on|off`、`--tail-start 14:30`，及邮件参数（`--email/--no-email/--email-preview/--to/--subject/--smtp-*/--mail-env`）。
- 定时任务 `MarketSentimentDaily1930`：`run_sentiment_daily.ps1` → `py market_sentiment.py`；**每周一~周五 21:30**；法定节假日 `trading_calendar.is_trading=False` 自动跳过；手册 `--asof` 不拦截。
