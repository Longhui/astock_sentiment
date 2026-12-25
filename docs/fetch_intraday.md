# fetch_intraday.py · 盘后三池 + 候选池 1 分钟线入库

## 一、目标

每天盘后把两类数据写入 CNE 数据湖，供 `market_sentiment.py` 的尾盘分时信号与后续分析使用：

1. **东财涨停池 / 炸板池 / 跌停池** → 数据湖 `limit_events`（含封板资金、首/末封板时间、炸板次数、连板数等，比用日线自行推导更准）；
2. **候选池 1 分钟线** → 数据湖 `minute_bars`（`frequency='1m'`）。

## 二、数据源

| 数据 | 接口 | 说明 |
|---|---|---|
| 涨停股池 | `push2ex.eastmoney.com/getTopicZTPool`（sort `fbt:asc`） | 字段：c 代码、m 市场、n 名称、p 价格(×1000)、zdp 涨跌幅、amount 成交额、ltsz 流通市值、tshare 总市值、hs 换手、lbc 连板数、fbt/lbt 首/末封板时间、fund 封板资金、zbc 炸板次数、zttj{days,ct} 涨停统计 |
| 炸板股池 | `getTopicZBPool`（sort `fbt:asc`） | 字段：无 fund/lbt/lbc；有 fbt、zbc、ztp 涨停价、zttj |
| 跌停股池 | `getTopicDTPool`（sort `fund:asc`，注意 sort 不能写 fbt） | 字段：fund 封单、lbt 末封板时间、fba 板上成交额、days 连续跌停、oc 开板次数 |
| 1 分钟线 | 东财 `push2his.eastmoney.com/api/qt/stock/kline/get?klt=1&fqt=0` | 免费接口只返回最新交易日约 240 根；volume 单位「手」→ ×100 转「股」；amount 单位「元」 |
| 1 分钟线（兜底） | 新浪 `quotes.sina.cn/.../getKLineData?symbol=sz002583&scale=1&datalen=1023` | 近 4–5 日完整 OHLCV，volume 已是「股」、amount「元」；东财被限频/连续失败时自动切换 |

- 三池返回带 `qdate`（实际交易日）；**非交易日请求也会返回上一交易日数据**，脚本以 `qdate` 为准入库，避免周末/节假日写错日期。
- 涨停池接口字段 `p` 原始值除以 1000 得价格；`fbt/lbt` 为 `HHMMSS` 整数（如 `92500` → `09:25:00`）。

## 三、写入数据湖的方式

数据湖 `cnequity.duckdb` 中 `limit_events` / `minute_bars` 原本是 `WHERE false` 的**空占位视图**（所有表都是 parquet 视图），无法直接 INSERT/DELETE。脚本采用与数据湖一致的方案：

1. 数据按交易日存储为本地 parquet 快照（默认 `intraday_lake/`，`--store-dir` 可改）：
   - `intraday_lake/limit_events/trade_date=YYYY-MM-DD.parquet`
   - `intraday_lake/minute_bars/trade_date=YYYY-MM-DD.parquet`
   - `intraday_lake/screener_results/trade_date=YYYY-MM-DD.parquet`（由 `stock_screener.py` 写入选股列、本脚本回填当日表现列，见第七节）
   - `intraday_lake/market_sentiment_daily/trade_date=YYYY-MM-DD.parquet`（由 `market_sentiment.py` 写入当日情绪面板行）
   - 同日重跑**幂等覆盖**当日文件；
2. 把 `cnequity.duckdb` 里的占位视图替换为读取这些 parquet 的视图：
   ```sql
   CREATE OR REPLACE VIEW limit_events AS
   SELECT * FROM read_parquet('F:/.../intraday_lake/limit_events/*.parquet', union_by_name = true);
   CREATE OR REPLACE VIEW minute_bars AS
   SELECT * FROM read_parquet('F:/.../intraday_lake/minute_bars/*.parquet', union_by_name = true);
   CREATE OR REPLACE VIEW screener_results AS
   SELECT * FROM read_parquet('F:/.../intraday_lake/screener_results/*.parquet', union_by_name = true);
   CREATE OR REPLACE VIEW market_sentiment_daily AS
   SELECT * FROM read_parquet('F:/.../intraday_lake/market_sentiment_daily/*.parquet', union_by_name = true);
   ```
   - `ensure_lake_views` 默认遍历 `LAKE_TABLES` = 上述四张表（读取方脚本可传 `tables=` 只注册自己写的表）；
   - 只替换「WHERE false」占位视图或本脚本创建的视图；遇到其他定义会报错保护、不覆盖；已是实体表则跳过；
   - `screener_results` / `market_sentiment_daily` 无占位视图，首次有快照后直接新建视图；
   - 若外部数据湖工具重建 duckdb 把视图重置回占位，下次运行脚本会自动重新注册（parquet 数据不丢）。

## 四、字段映射（limit_events）

| 列 | 涨停池(zt) | 炸板池(zb) | 跌停池(dt) |
|---|---|---|---|
| `limit_type` | `涨停` | `炸板` | `跌停` |
| `close` | p/1000 | p/1000 | p/1000 |
| `pct_change` | zdp | zdp | zdp |
| `amount` | amount | amount | amount |
| `amount_at_limit` | NULL | NULL | fba（板上成交额） |
| `seal_amount` | fund（封板资金） | NULL | fund（封单资金） |
| `float_market_cap` / `total_market_cap` | ltsz / tshare | ltsz / tshare | ltsz / tshare |
| `turnover_rate` | hs | hs | hs |
| `first_limit_time` | fmt(fbt) | fmt(fbt) | NULL |
| `last_limit_time` | fmt(lbt) | NULL | fmt(lbt) |
| `open_count` | zbc | zbc | oc |
| `consecutive_limits` | lbc（连板数） | NULL | days（连续跌停） |
| `recent_limit_ups` / `recent_window_days` | zttj.ct / zttj.days | zttj.ct / zttj.days | NULL |
| `source` | `eastmoney_ztpool` | `eastmoney_zbpool` | `eastmoney_dtpool` |

`minute_bars` 列：`symbol, trade_date, bar_time, frequency='1m', open, high, low, close, volume(股), amount(元), source('eastmoney_kline_klt1'|'sina_kline_1m'), data_version, fetched_at`。

## 五、候选池（拉 1 分钟线的股票）

`当日三池全部股票 ∪ 上一交易日连板最高两档（limit_events 中昨日涨停且 consecutive_limits ≥ max(2, 最高板−1)）`。
- 三池里的涨停/炸板/跌停股即当日"曾触板"股票；昨日高标用于观察"断板后尾盘是否跳水"；
- 一般 50–100 只，每只 1 个请求；按 `--delay 0.35` 秒间隔抓取。

## 六、限速 / 重试 / 缓存

- `--delay 0.35`：请求间隔秒（带随机抖动）；`--retries 3`：指数退避重试；`--backoff 1.0`；`--timeout 15`。
- 缓存目录 `_cache_intraday/`：
  - `pools_YYYYMMDD.json`：三池原始返回（含 `_qdate`）
  - `minute_YYYYMMDD.csv`：当日已抓的 1m 线，**每抓完一只即落盘**，中断可续跑、已缓存不重抓；`--force` 强制重抓。
- 分钟线数据源策略 `--minute-source auto|eastmoney|sina`（默认 auto）：东财优先；东财连续失败 2 次则本批剩余直接走新浪兜底。

## 七、选股结果当日涨幅回填（`screener_results`）

21:00 在三池与分钟线入库之后，回填当日（`iso`）选股结果的涨跌情况（`update_screener_performance`；`--skip-pools` / `--skip-minutes` 时同样执行）：

1. 读 `screener_results` 中 `trade_date = iso` 的当日选股（`stock_screener.py` 07:00 写入）；视图为空/不存在时回退直读 `intraday_lake/screener_results/trade_date=<iso>.parquet`；无记录则跳过；
2. 行情取 `daily_bars` 当日 `open/high/low/close/pre_close`（`pre_close` 缺失用上一交易日 close 兜底）→ `perf_open, perf_high, perf_low, perf_close, perf_pc, open_pct=(open/pc−1)×100, chg_pct=(close/pc−1)×100`；
3. 状态取当日 `limit_events` 的 `limit_type`（涨停/炸板/跌停），无记录为「—」，无当日行情的个股为「停牌」；若当日 `limit_events` 无任何记录（历史日无三池快照 / 抓取失败）→ 回退用 `daily_bars` 按涨跌停价口径推导涨停/跌停/炸板（`limit_ratio`：主板 10%、创业板/科创板 20%、北交所 30%、ST 5%，新股上市 10 个自然日内不计）；
4. 与选股列合并后写回 `intraday_lake/screener_results/trade_date=<iso>.parquet`（保留全部选股列，幂等覆盖），`perf_updated_at` 记录回填时间；
5. 若数据湖 `daily_bars` 暂无 `iso` 当日行情（数据尚未入库）→ 打印警告、不改写快照（可稍后重跑 `fetch_intraday.py --date YYYYMMDD` 补回填）。

日志输出回填汇总（有效只数、上涨/下跌/平盘、平均涨跌幅），并在末尾回读校验 `screener_results[iso]` 的行数与已回填只数。

## 八、节假日与交易日

- 未显式传 `--date` 时先查 `trading_calendar` 今天的 `is_trading`：`False` → 打印 `YYYY-MM-DD 非交易日（休市），跳过当日三池与分钟线抓取` 并退出（不请求、不写库）——与开盘速报的节假日跳过逻辑一致；
- `--date` 显式指定时不做拦截（用于补历史数据）；`resolve_trade_date` 也会对非交易日回退最近交易日。
- 入库前校验：若三池返回的 `qdate` 与请求日期不同，按 `qdate` 实际交易日入库并提示。

## 九、用法与定时任务

```bash
python fetch_intraday.py                    # 默认今天（非交易日跳过）
python fetch_intraday.py --date 20261218    # 指定交易日
python fetch_intraday.py --skip-minutes     # 只抓三池
python fetch_intraday.py --skip-pools       # 只抓分钟线
python fetch_intraday.py --force            # 忽略缓存重抓
python fetch_intraday.py --minute-source sina  # 强制新浪 1m
```

- 其他参数：`--db`、`--delay`、`--retries`、`--backoff`、`--timeout`、`--cache-dir`、`--store-dir`。
- 定时任务 `FetchIntradayDaily2100`：`run_fetch_intraday_daily.ps1` → `py fetch_intraday.py --minute-source auto`；**每日 21:00**（安排在 21:30 情绪日报之前），法定节假日自动跳过。
