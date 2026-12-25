# stock_screener.py · 选股策略

## 一、策略目标

从全市场 A 股中筛出 **"接近阶段新高 + 形态台阶向上 + 均线多头 + 量价爬坡 + 换手活跃 + 市值适中"** 的股票，按综合评分排序；可叠加 `stock_energy.py` 的趋势能量评级，按能量由强到弱重新排序发送邮件。

## 二、选股条件（全部满足才入选）

| # | 条件 | 默认阈值 / 参数 | 计算口径 |
|---|---|---|---|
| ① | 距高点 > 90% | `--high-window 120` | 最新收盘价 ÷ 近 120 个交易日最高收盘价 > 90% |
| ② | 站上 MA60 | — | 最新收盘价 > MA60（60 日简单均线） |
| ③ | 台阶向上 + 回调 | `--c3-mode stair`、`--c3-tolerance 0.01`、`--pullback 0.03` | 近 63 日三等分（各 21 日），**每段最高收盘 ≥ 前段 × (1 − 容差)**（默认 ±1% 容差）；且窗口内从滚动高点最大回撤 ≥ 3%（"有回调"） |
| ④ | 爬坡 | `--r2-mode log`、`--r2-window 30`、`--r2-min 0.3`、`--ma60-slope-min -0.3` | MA20 > MA60；**MA60 相对 20 日前变化率 ≥ −0.3%**（允许微降）；近 30 日**对数收盘价**线性回归斜率 > 0 且 **R² ≥ 0.3**；最新价 > MA20 |
| ⑤ | 换手活跃 | `--turnover-window 20`、`--min-turnover 3`、`--max-turnover 0` | 近 20 日平均换手率 = mean(成交量 ÷ 流通股本 × 100%)；3% < 均值 ≤ 上限（上限 0 表示不设） |
| ⑥ | 综合评分 > 70 | `--min-score 70` | 见下方评分公式 |
| ⑦ | 市值区间 | `--min-mv 50 --max-mv 200`（定时任务传参） | 估值表 `valuation_metrics.total_mv`（亿元，取 ≤ as-of 最新一条） |

- 历史不足 250 个交易日或最新交易日无数据（停牌）的股票直接跳过。
- ③ 的严格原版：`--c3-mode strict`（近 63 日所有局部反弹高点依次抬高 + 相邻高点间 ≥3% 回调）。
- ④ 的旧版口径：`--r2-mode price`（价格水平回归）、`--r2-window 60`、`--ma60-slope-min 0`。
- 前四条件命中数、换手命中数、评分过滤数会打印为"条件漏斗"。

## 三、综合评分公式

```
score = 0.45 × ratio_250high                    # 距 N 日高点百分比（最高约 45 分）
      + 25   × R²(近 N 日对数收盘价线性回归)       # 趋势线性度（0–25）
      + 15   × clip(偏离MA60%, -10, 10) / 10     # 价格强度（−15 ~ +15）
      + 10   × clip(MA60 20日斜率%, -5, 5) / 5   # 中期均线动能（−10 ~ +10）
      + 均线分 (0–10)                            # 多头排列评分，见下
      + 换手趋势分 (0–10)                         # 换手放大趋势，见下
```

- **均线分（0–10）**：MA10>MA20 +2、MA20>MA30 +2、MA30>MA60 +2；完整多头排列（MA10>MA20>MA30>MA60）额外 +4。
- **换手趋势分（0–10）**：对近 20 日每日换手率做线性回归，取相对斜率 = 斜率 ÷ 均值 × 100（%/日）；`clip(相对斜率 × 2.5, 0, 10)`。走平/下降 = 0 分，日均放大 4% 以上封顶 10 分。
- 排序：`score` 降序 → `ratio_250high` → `r2_60d`。

## 四、趋势能量评级排序（`--with-energy`）

启用后对每只入选股调用 `stock_energy.analyze_energy(g, support_window)`（详见 [stock_energy.md](stock_energy.md)）：

- 输出 `选股结果_能量排序_<asof>.csv` / `.md`：按 **能量评级（强→偏强→中性→偏弱→弱）→ 能量分 → 综合评分** 排序；
- 输出 `能量评分构成_<asof>.csv`：逐股 6 个维度的得分 + 理由 + 评分修正 + 提醒 + 操作提示；
- 邮件正文与纯文本也切换为能量排序，并在正文中加入能量判断规则说明；**附件为 `选股结果_能量排序_<asof>.csv` + `能量评分构成_<asof>.csv` 两个 CSV**（不再附 md）。

## 五、数据来源与口径

- 行情：`daily_bars_adj` 前复权 `qfq_open/high/low/close` + `volume`（股）、`amount`（元）。
- 市值：`valuation_metrics.total_mv`（元 → 亿元）。
- 流通股本：`valuation_metrics.float_mv ÷ daily_bars.close(当日未复权收盘)`（股）；用于计算换手率 = 成交量 ÷ 流通股本 × 100%。
- 均线：MA5/10/20/30/60 为收盘价简单移动平均。

## 六、主要命令行参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `--db` | `F:\work\ai-berkshire\data\cnequity\duckdb\cnequity.duckdb` | 数据湖路径 |
| `--asof` | 数据湖最新交易日 | 指定筛选日（显式指定时不做节假日拦截） |
| `--high-window` | 120 | 条件①回看天数 |
| `--c3-mode` | stair | strict / stair |
| `--c3-tolerance` | 0.01 | 台阶容差（±1%） |
| `--swing-window` / `--pullback` | 63 / 0.03 | 台阶窗口 / 最小回撤 |
| `--r2-mode` / `--r2-window` / `--r2-min` | log / 30 / 0.3 | 爬坡回归口径、窗口、R² 下限 |
| `--ma60-slope-min` | -0.3 | MA60 20 日变化率下限（%） |
| `--min-turnover` / `--max-turnover` / `--turnover-window` | 3 / 0 / 20 | 换手率区间与窗口 |
| `--min-score` | 70 | 综合评分下限 |
| `--min-mv` / `--max-mv` | 0 / 0（定时任务传 50 / 200） | 总市值区间（亿元） |
| `--with-energy` / `--energy-support-window` | off / 30 | 能量评级排序与回踩回溯窗口 |
| `--exclude-st` / `--top` / `--outdir` | off / 50 / `.` | 排除 ST / 展示前 N / 输出目录 |
| `--store-dir` | 脚本目录 `intraday_lake` | 数据湖 parquet 存储目录（`screener_results` 快照写入其中） |
| `--hist-window` / `--hist-window2` | 7 / 14 | 两个「近 N 个交易日入选次数」窗口（含当日；列名固定 `hist7_count` / `hist14_count`） |
| `--history-file` | 脚本目录 `选中历史.csv` | 入选历史 CSV（仍每次写入；仅当 `screener_results` 不可用时用于入选次数回退统计） |
| `--email` / `--no-email` / `--email-preview` / `--to` / `--subject` / `--smtp-*` / `--mail-env` | — | 邮件开关与 SMTP 配置（默认自动读取 `.mail.env`） |
| `--no-em-sync` / `--em-env` / `--em-grade` | off / 脚本目录 `.em.env` / `强` | 东方财富自选同步：默认在正式每日运行（未传 `--asof`、非 `--no-email`/`--email-preview`、启用 `--with-energy`）时把 `energy_grade == 强` 的选股同步到自选；详见 [em_watchlist.md](em_watchlist.md) |

## 七、输出文件

- `选股结果_<asof>.csv` / `.md`：按综合评分排序的入选名单（全量列：symbol,name,close,total_mv,ratio_250high,close_vs_ma60,ma10/20/30/60,ma_bull,ma_score,avg_turnover,turn_trend_pct,turn_score,ma60_slope_20d,slope_60d_pct,r2_60d,pivot_n,max_pullback,pivot_highs,score,last_date）。
- `选股结果_能量排序_<asof>.csv` / `.md`、`能量评分构成_<asof>.csv`：启用 `--with-energy` 时生成。
- 邮件：主题 `爬坡选股结果 <asof>：N 只（能量排序）`；HTML 表格 + 纯文本 + 能量判断规则段落 + 2 个 CSV 附件。
- 邮件新增 **近 N 日入选** 两列（默认近 7 / 近 14 个交易日，含当日）：统计该股最近 N 个交易日被选中的次数，在邮件正文/HTML 表格与 `选股结果_能量排序_<asof>.csv` 中加 `hist7_count` 与 `hist14_count` 列（`--hist-window` 7 / `--hist-window2` 14 可调，列名固定）。
  - 数据来源：**CNE 数据湖 `screener_results` 表**（窗口 = `daily_bars_adj` 中 ≤ asof 的最近 N 个交易日；计 `sel_date < asof` 的历史行按 `sel_date` 去重 + 当日入选 +1）；视图为空/不可用时回退本地 `intraday_lake/screener_results/*.parquet`；仍无数据才回退 `选中历史.csv`（`recent_selection_counts`）。脚本每次运行仍把当日入选写入 `选中历史.csv`（trade_date, symbol, name, score，供人工查看与回退）。

## 八、写入数据湖 `screener_results`（每日选股入库）

每次运行在邮件结果确定后（含 `hist7_count`、`hist14_count`）把当日选股结果写入数据湖新表 `screener_results`（沿用 `limit_events` 的 parquet 快照 + 视图方案）：

- 快照：`intraday_lake/screener_results/trade_date=YYYY-MM-DD.parquet`（`--store-dir` 可改），同日重跑**幂等覆盖**；
- 视图：`CREATE OR REPLACE VIEW screener_results AS SELECT * FROM read_parquet('<store>/screener_results/*.parquet', union_by_name = true)`（由 `fetch_intraday.ensure_lake_views` 注册；本脚本写快照后先关闭只读连接、再开短暂读写连接注册视图，注册失败只告警 —— parquet 已落盘，下次 `fetch_intraday` 会重试注册）；
- 日期语义：**`trade_date` = 选股适用的交易日** = `asof` 的下一个交易日（查 `trading_calendar.is_trading`；如周五收盘选股 → 下周一；查不到则退回 `asof` 并告警）；`sel_date` = 选股数据日（`asof`）；
- 列：`trade_date, sel_date, rank, symbol, name, close, total_mv, ratio_250high, score, energy_score, energy_grade, energy_env, energy_align, energy_vp, energy_kline, energy_support, energy_action, hist7_count, hist14_count, created_at`（选股信息；`rank` 为最终排序名次，`--with-energy` 时为能量排序）；当日表现列 `perf_open, perf_high, perf_low, perf_close, perf_pc, open_pct, chg_pct, status, perf_updated_at` 由 `fetch_intraday.py` 盘后回填（本脚本写快照时不带这些列，`union_by_name` 视图自动补 NULL，见 [fetch_intraday.md](fetch_intraday.md)）；
- 入选 0 只时不写快照（不创建当日空文件）。

### 同步到东方财富自选（默认开启）

正式每日运行时（未传 `--asof`、非 `--no-email`/`--email-preview`、启用 `--with-energy`），脚本在写完 `screener_results` 后调用 `em_watchlist.sync_from_frame()`，把能量评级 `energy_grade == 强`（`--em-grade` 可改）的股票同步到东方财富默认自选组：

- 授权：`.em.env`（脚本目录，gitignore）里的 `EM_MX_APIKEY`（妙想 Skills 平台领取）；未配置则跳过；
- 替换策略：本地台账 `<store_dir>/em_watchlist_state.json` 只记脚本自己加进去的代码，每日先删「台账里有、今日名单没有」再加「今日名单有、当前自选没有」，不动你手动加的自选股；
- 关闭：`--no-em-sync`；同步失败只打印告警，不影响选股、写入数据湖与发信；详见 [em_watchlist.md](em_watchlist.md)。

## 九、定时任务

- `StockScreenerDaily830`：`run_screener_daily.ps1` → `py stock_screener.py --high-window 120 --c3-mode stair --c3-tolerance 0.01 --r2-min 0.3 --r2-window 30 --ma60-slope-min -0.3 --min-turnover 3 --max-turnover 0 --min-score 70 --min-mv 50 --max-mv 200 --with-energy --energy-support-window 30`
- 触发：**周二~周六 07:00**（去掉周日、周一）；法定节假日通过 `trading_calendar.is_trading=False` 自动跳过（不跑不发信）。
