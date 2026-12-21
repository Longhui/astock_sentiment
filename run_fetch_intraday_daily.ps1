# 每日盘后数据抓取：东财涨停/炸板/跌停池 + 候选池 1 分钟线 → 数据湖
# 由 Windows 计划任务 FetchIntradayDaily2100 每天 21:00 调用（排在 21:30 情绪日报任务之前）
$ErrorActionPreference = "Continue"
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $scriptDir

# 保证 Python 输出中文时按 UTF-8 写出
$env:PYTHONIOENCODING = "utf-8"
$env:PYTHONUTF8 = "1"

$logDir = Join-Path $scriptDir "logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir ("fetch_intraday_{0:yyyyMMdd}.log" -f (Get-Date))
$outTmp = Join-Path $env:TEMP ("fetch_intraday_out_{0}.log" -f $PID)
$errTmp = Join-Path $env:TEMP ("fetch_intraday_err_{0}.log" -f $PID)

"[{0:yyyy-MM-dd HH:mm:ss}] start" -f (Get-Date) | Out-File -FilePath $log -Append -Encoding utf8

$code = 1
try {
    $py = (Get-Command py.exe -ErrorAction SilentlyContinue).Source
    if (-not $py) { $py = "py" }
    $scriptArgs = @("fetch_intraday.py", "--minute-source", "auto")
    $proc = Start-Process -FilePath $py -ArgumentList $scriptArgs `
        -WorkingDirectory $scriptDir -WindowStyle Hidden -Wait -PassThru `
        -RedirectStandardOutput $outTmp -RedirectStandardError $errTmp
    $code = $proc.ExitCode

    if (Test-Path $outTmp) {
        $txt = Get-Content -Path $outTmp -Raw -Encoding utf8
        if ($txt) { $txt.TrimEnd() | Out-File -FilePath $log -Append -Encoding utf8 }
    }
    if (Test-Path $errTmp) {
        $err = Get-Content -Path $errTmp -Raw -Encoding utf8
        if ($err) { "[stderr]" | Out-File -FilePath $log -Append -Encoding utf8; $err.TrimEnd() | Out-File -FilePath $log -Append -Encoding utf8 }
    }
} catch {
    "ERROR: $($_.Exception.Message)" | Out-File -FilePath $log -Append -Encoding utf8
} finally {
    Remove-Item $outTmp, $errTmp -Force -ErrorAction SilentlyContinue
}

"[{0:yyyy-MM-dd HH:mm:ss}] exit={1}" -f (Get-Date), $code | Out-File -FilePath $log -Append -Encoding utf8
exit $code
