# 每日定时运行：大盘情绪日报并发送邮件
# 由 Windows 计划任务 MarketSentimentDaily1930 每天 19:30 调用
$ErrorActionPreference = "Continue"
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $scriptDir

# 保证 Python 输出中文时按 UTF-8 写出
$env:PYTHONIOENCODING = "utf-8"
$env:PYTHONUTF8 = "1"

$logDir = Join-Path $scriptDir "logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir ("sentiment_{0:yyyyMMdd}.log" -f (Get-Date))
$outTmp = Join-Path $env:TEMP ("sentiment_out_{0}.log" -f $PID)
$errTmp = Join-Path $env:TEMP ("sentiment_err_{0}.log" -f $PID)

"[{0:yyyy-MM-dd HH:mm:ss}] start" -f (Get-Date) | Out-File -FilePath $log -Append -Encoding utf8

$code = 1
try {
    $py = (Get-Command py.exe -ErrorAction SilentlyContinue).Source
    if (-not $py) { $py = "py" }
    $scriptArgs = @("market_sentiment.py")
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
