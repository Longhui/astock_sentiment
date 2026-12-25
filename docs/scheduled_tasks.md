# 定时任务（Windows 任务计划程序）

## 一、任务总览

| 任务名 | 触发时间 | 星期限制 | 包装脚本 | 执行脚本 | 日志 |
|---|---|---|---|---|---|
| `StockScreenerDaily830` | 07:00 | 周二~周六（去掉周日、周一） | `run_screener_daily.ps1` | `stock_screener.py`（带 `--with-energy` 等全部参数；选股后默认把能量评级「强」同步到东方财富自选，需脚本目录 `.em.env` 配好 `EM_MX_APIKEY`，`--no-em-sync` 可关） | `logs\screener_YYYYMMDD.log` |
| `OpeningSentimentDaily` | 09:32 / 09:45 / 10:00 / 10:30 / 14:30（5 个触发器） | 周一~周五（去掉周六、周日） | `run_opening_daily.ps1` | `opening_sentiment.py`（邮件主题「盘中情绪速报」） | `logs\opening_YYYYMMDD.log` |
| `FetchIntradayDaily2100` | 21:00（每日） | 无 | `run_fetch_intraday_daily.ps1` | `fetch_intraday.py --minute-source auto` | `logs\fetch_intraday_YYYYMMDD.log` |
| `MarketSentimentDaily1930` | 21:30 | 周一~周五（去掉周六、周日） | `run_sentiment_daily.ps1` | `market_sentiment.py` | `logs\sentiment_YYYYMMDD.log` |

每日流水线顺序：`21:00 fetch_intraday` → `21:30 market_sentiment`（消费刚入库的 `limit_events` / `minute_bars`）；次日 `07:00 stock_screener` → `09:32/09:45/10:00/10:30/14:30 opening_sentiment`（盘中速报对照前一晚情绪日报的预判）。

## 二、节假日跳过（两层保护）

1. **计划任务层**：三个任务使用 `Weekly` 触发器 + `DaysOfWeek` 掩码去掉周末：
   - `StockScreenerDaily830`：`DaysOfWeek = 124`（周二 4 + 周三 8 + 周四 16 + 周五 32 + 周六 64）
   - `OpeningSentimentDaily` 五个触发器：`DaysOfWeek = 62`（周一 2 + 周二 4 + 周三 8 + 周四 16 + 周五 32）
   - `MarketSentimentDaily1930`：`DaysOfWeek = 62`
2. **脚本层**：四个脚本在未显式指定 `--asof` / `--date` 时都会查数据湖 `trading_calendar` 当天的 `is_trading`；为 `False`（法定节假日）时打印"非交易日（休市），跳过…"并直接退出，**不请求网络、不写数据、不发邮件**。手动传 `--asof` / `--date` 不拦截。

## 三、包装脚本说明

四个 `run_*_daily.ps1` 结构一致：
- `Set-Location` 到脚本目录（运行期缓存、`.mail.env`、`intraday_lake` 都相对该目录）；
- 设置 `PYTHONIOENCODING=utf-8`、`PYTHONUTF8=1`，保证重定向日志中文正常；
- `Start-Process py.exe -ArgumentList @(...) -WindowStyle Hidden -Wait -PassThru` 运行 Python，把 stdout/stderr 重定向到临时文件后追加到日志（日志开头/结尾记录 `start` / `exit=<code>`）；
- **文件必须以 UTF-8 with BOM 保存**：Windows PowerShell 5.1 读取无 BOM 的 UTF-8 脚本会按 GBK 解析，中文注释会导致语法错误。

## 四、注册任务（示例）

```powershell
$ps = "$env:SystemRoot\System32\WindowsPowerShell\v1.0\powershell.exe"
$action = New-ScheduledTaskAction -Execute $ps `
  -Argument '-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File "F:\work\multica\scripts\run_sentiment_daily.ps1"' `
  -WorkingDirectory "F:\work\multica\scripts"
$trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Monday,Tuesday,Wednesday,Thursday,Friday -At "21:30"
$principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Hours 1) `
  -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName "MarketSentimentDaily1930" -Action $action -Trigger $trigger `
  -Principal $principal -Settings $settings -Force
```

设定说明：当前用户登录态运行（Interactive）、错过触发补跑（StartWhenAvailable）、单次最长 1 小时、电池供电也运行。

## 五、常用维护命令

```powershell
# 查看任务状态与下次运行
Get-ScheduledTask -TaskName StockScreenerDaily830,OpeningSentimentDaily,FetchIntradayDaily2100,MarketSentimentDaily1930 | Select TaskName, State
Get-ScheduledTaskInfo -TaskName StockScreenerDaily830

# 立即手动触发一次
Start-ScheduledTask -TaskName OpeningSentimentDaily

# 修改触发时间 / 星期（示例：把 21:30 任务改为周一~周五 21:30）
$t = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Monday,Tuesday,Wednesday,Thursday,Friday -At "21:30"
Set-ScheduledTask -TaskName MarketSentimentDaily1930 -Trigger $t

# 取消/删除任务
Unregister-ScheduledTask -TaskName OpeningSentimentDaily -Confirm:$false
```

## 六、注意事项

- 定时任务引用的脚本在运行目录（本机 `F:\work\multica\scripts`）；本仓库为源码与文档副本，部署到新机器需同步脚本并按本机路径调整任务中的 `-File` / `-WorkingDirectory` 与脚本内的 `DB_DEFAULT`。
- 任务在电脑开机且该账户登录时运行；休眠期间错过的触发会在唤醒后补跑（StartWhenAvailable）。
- 邮件凭据只在 `.mail.env`（不入库）；收件人由 `SCREENER_MAIL_TO` 决定，四个任务共用。
