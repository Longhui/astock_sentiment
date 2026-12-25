# astock_sentiment · A股情绪与选股工具集

一套基于 **CNEquity 数据湖（DuckDB + Parquet）** 与免费实时行情接口的 A 股短线情绪 / 选股 / 趋势能量分析工具集。
覆盖「盘后数据入库 → 次日早盘选股 → 开盘情绪验证 → 收盘情绪复盘」的完整短线情绪流水线，并带 Windows 定时任务与 163 邮件推送。

## 一、脚本一览

| 脚本 | 作用 | 运行时间（Windows 计划任务） | 详细说明 |
|---|---|---|---|
| `stock_screener.py` | **选股**：120 日高点 + 台阶向上 + 站上 MA60 + 爬坡 R² + 换手 + 评分 + 市值过滤，可叠加趋势能量评级排序，邮件推送；结果写入数据湖 `screener_results`；并把能量评级「强」的选股同步到东方财富自选 | 周二~周六 07:00（`StockScreenerDaily830`） | [docs/stock_screener.md](docs/stock_screener.md) |
| `em_watchlist.py` | **东方财富自选同步**：走妙想 Skills API（`EM_MX_APIKEY`，`.em.env`），默认自选组 + 本地台账每日替换（只删脚本自己加的）；也可单独 CLI 跑 | 由 `stock_screener.py` 每日调用，也可手动跑 | [docs/em_watchlist.md](docs/em_watchlist.md) |
| `stock_energy.py` | **个股趋势能量**：均线 × 量价 × K线 六维打分，0–100 分 → 强/偏强/中性/偏弱/弱 | 作为库被 `stock_screener.py --with-energy` 调用，也可单独跑 | [docs/stock_energy.md](docs/stock_energy.md) |
| `opening_sentiment.py` | **盘中情绪速报（9:25–10:30，邮件主题「盘中情绪速报」，原名开盘情绪速报）**：昨日涨停/连板/高标的开盘溢价、一字/核按钮、实时涨跌停对比、预案验证；每次速报写入数据湖 `market_sentiment_daily`（`kind='open'` 行，保留当日各时点快照） | 周一~周五 09:32 / 09:45 / 10:00 / 10:30 / 14:30（`OpeningSentimentDaily`） | [docs/opening_sentiment.md](docs/opening_sentiment.md) |
| `market_sentiment.py` | **大盘短线情绪日报**：涨停/跌停/炸板/连板/晋级率/溢价/成交额六维仪表盘 + 情绪周期阶段 + 尾盘分时信号 + 当日选股表现 + 次日预案；当日情绪面板写入数据湖 `market_sentiment_daily` | 周一~周五 21:30（`MarketSentimentDaily1930`） | [docs/market_sentiment.md](docs/market_sentiment.md) |
| `fetch_intraday.py` | **盘后数据入库**：东财涨停/炸板/跌停池 → `limit_events`；候选池 1 分钟线 → `minute_bars`；回填当日 `screener_results` 选股涨幅 | 每日 21:00（`FetchIntradayDaily2100`，节假日跳过） | [docs/fetch_intraday.md](docs/fetch_intraday.md) |
| `run_*_daily.ps1` | 四个 Windows 计划任务的包装脚本（UTF-8 BOM、隐藏窗口、日志落盘） | — | [docs/scheduled_tasks.md](docs/scheduled_tasks.md) |

## 二、数据流

```
              ┌────────────────────── 数据湖 cnequity.duckdb ──────────────────────┐
              │ daily_bars_adj / daily_bars / valuation_metrics / instruments       │
              │ limit_events · minute_bars · screener_results · market_sentiment_daily        │
              │ ← intraday_lake/*.parquet 视图                                                │
              └───────────────▲──────────────────────────────▲──────────────────────┘
                              │ 21:00                         │ 读取
                    fetch_intraday.py ◄── 东财三池 / 1m线       │
                                                             │
  07:00  stock_screener.py ──调用──► stock_energy.py          │
         └─ 选股候选 → 能量评级排序 → 邮件（附件 CSV × 2）      │
  09:32/09:45/10:00/10:30/14:30  opening_sentiment.py ── 腾讯实时快照 + 东财实时三池 ──► 邮件
  21:30  market_sentiment.py ── 日线 + limit_events + minute_bars ──► 邮件
```

- **历史/日线数据**：读取 `cnequity.duckdb`（默认 `F:\work\ai-berkshire\data\cnequity\duckdb\cnequity.duckdb`，可用 `--db` 指定）。
- **实时数据（开盘速报）**：腾讯批量行情 `qt.gtimg.cn`（50 只/批，1 请求）+ 东财 `push2ex` 涨停/炸板/跌停池（实时）。
- **盘后三池与分钟线**：`fetch_intraday.py` 写入本地 parquet（`intraday_lake/`），并把数据湖里的占位视图 `limit_events` / `minute_bars` 替换为读取这些 parquet 的视图。
- **每日选股结果**：`stock_screener.py` 把当日选股写入数据湖 `screener_results`（`trade_date`=选股适用交易日）；`fetch_intraday.py` 盘后回填当日涨幅，`market_sentiment.py` 读取生成「当日选股表现」。选股后（默认）由 `em_watchlist.py` 把能量评级「强」的股票同步到东方财富自选（妙想 API，默认自选组 + 本地台账 `intraday_lake/em_watchlist_state.json`，只删脚本自己加的，不动手动自选股）。
- **每日市场情绪**：数据湖 `market_sentiment_daily` 每日多行——`opening_sentiment.py` 每次盘中速报写一行 `kind='open'`（`snapshot_time='HH:MM'`，当日 09:32/09:45/10:00/10:30/14:30 都保留），`market_sentiment.py` 写一行 `kind='close'`（收盘情绪面板）。

## 三、快速开始

### 1. 环境

- Python 3.11+，依赖见 `requirements.txt`：`pip install -r requirements.txt`
- Windows（定时任务用 PowerShell 包装脚本）；Linux/macOS 可直接跑 Python 脚本

### 2. 配置邮件（`.mail.env`，不入库）

复制 `.mail.env.example` 为 `.mail.env` 并填写：

```
SCREENER_SMTP_USER=you@163.com
SCREENER_SMTP_PASS=你的163客户端授权码
SCREENER_MAIL_TO=you@163.com,other@example.com
SCREENER_SMTP_HOST=smtp.163.com
SCREENER_SMTP_PORT=465
```

所有脚本共用这一份配置；**`.mail.env` 已加入 `.gitignore`，请勿提交到仓库**。

### 2.1 配置东方财富自选同步（`.em.env`，不入库）

复制 `.em.env.example` 为 `.em.env`（脚本目录）并填入妙想 Skills 平台领取的 API Key：

```
EM_MX_APIKEY=你的妙想APIKey
```

未配置则选股脚本自动跳过自选同步。详见 [docs/em_watchlist.md](docs/em_watchlist.md)。

### 3. 常用命令

```bash
# 选股（默认参数已是最新规则；--with-energy 启用能量评级排序并出能量评分构成附件）
python stock_screener.py --with-energy --no-email --outdir out

# 单只/多只个股趋势能量
python stock_energy.py 002583 300369

# 盘中情绪速报（盘中运行；同一分钟内重复调用直接读缓存）
python opening_sentiment.py

# 收盘晚情绪日报（可用 --asof 指定历史交易日）
python market_sentiment.py --asof 2026-12-18 --no-email

# 盘后拉三池 + 候选池 1m 线入库
python fetch_intraday.py
```

常用关闭邮件/预览参数（各邮件脚本一致）：`--no-email`、`--email-preview`（只生成 `.eml`）。

## 四、目录结构

```
astock_sentiment/
├── README.md
├── requirements.txt
├── .gitignore
├── .mail.env.example              # 邮件配置模板（复制为 .mail.env）
├── .em.env.example                # 东方财富自选配置模板（复制为 .em.env）
├── stock_screener.py              # 选股 + 能量排序 + 邮件
├── em_watchlist.py                # 东方财富自选同步（妙想 API + 本地台账）
├── stock_energy.py                # 个股趋势能量评分（可被 import）
├── opening_sentiment.py           # 开盘情绪速报（分钟级缓存）
├── market_sentiment.py            # 大盘短线情绪日报
├── fetch_intraday.py              # 盘后三池 + 1分钟线入库
├── run_screener_daily.ps1         # 定时任务包装脚本 × 4
├── run_sentiment_daily.ps1
├── run_fetch_intraday_daily.ps1
├── run_opening_daily.ps1
└── docs/
    ├── stock_screener.md
    ├── em_watchlist.md
    ├── stock_energy.md
    ├── opening_sentiment.md
    ├── market_sentiment.md
    ├── fetch_intraday.md
    └── scheduled_tasks.md
```

运行期产物（不纳入版本管理，已写入 `.gitignore`）：`logs/`、`_cache_intraday/`、`_cache_opening/`、`intraday_lake/`、`选股结果_*.csv/md`、`能量评分构成_*.csv`、`情绪日报_*.md`、`情绪面板_*.csv`、`开盘情绪_*.md`、`邮件预览_*.eml` 等。

## 五、定时任务（Windows 任务计划程序）

| 任务名 | 触发 | 运行内容 | 周末/节假日 |
|---|---|---|---|
| `StockScreenerDaily830` | 周二~周六 07:00 | 选股 + 能量评级排序 + 邮件 + 东方财富自选同步（强评级） | 周末不触发；节假日 `is_trading=False` 跳过 |
| `OpeningSentimentDaily` | 周一~周五 09:32 / 09:45 / 10:00 / 10:30 / 14:30 | 盘中情绪速报 + 邮件 | 周末不触发；节假日跳过 |
| `FetchIntradayDaily2100` | 每日 21:00 | 三池 + 候选池 1m 线入库 | 节假日跳过（周几不限制） |
| `MarketSentimentDaily1930` | 周一~周五 21:30 | 情绪日报 + 邮件 | 周末不触发；节假日跳过 |

- 包装脚本均在 `F:\work\multica\scripts` 下运行（运行期配置、缓存、数据湖视图路径与脚本目录绑定），本仓库为源码 + 文档副本；部署到新机器时需按本机路径调整 `DB_DEFAULT` / 任务里的脚本路径。
- 节假日判断依据数据湖 `trading_calendar.is_trading`；手动传 `--asof` / `--date` 时不拦截。
- 详见 [docs/scheduled_tasks.md](docs/scheduled_tasks.md)。

## 六、策略设计原则

- **三者交叉确认**：选股看「位置 + 形态 + 量能」，个股能量看「均线结构 × 量价 × K线」，情绪看「指数氛围 + 短线情绪 + 赚钱效应」。
- **规则透明**：所有阈值、权重、封顶规则都写在脚本顶部常量与 CLI 参数里，并在对应 docs 中逐条说明。
- **容错**：实时/免费接口限频时自动重试、降级数据源（东财→新浪）、分钟级缓存（`_cache_opening/`）；数据缺失显示「—」而不是报错。
- **口径一致**：涨停/跌停价按主板 10%、创业板/科创板 20%、北交所 30%、主板 ST 5% 统一计算（新股上市 10 个自然日内不计）。

## 七、免责声明

本项目仅用于个人研究与技术学习；所有信号、评分、评级均为规则化统计结果，不构成任何投资建议。免费行情接口为非官方公开接口，可能变动或限频，请自行评估使用风险。
