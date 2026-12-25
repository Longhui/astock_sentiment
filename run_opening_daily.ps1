# 盘中情绪速报定时运行（09:32 / 09:45 / 10:00 / 10:30 / 14:30）：拉取实时行情 → 生成速报 → 发送邮件
# 由 Windows 计划任务 OpeningSentimentDaily 调用
$ErrorActionPreference = "Continue"
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $scriptDir

$env:PYTHONIOENCODING = "utf-8"
$env:PYTHONUTF8 = "1"

$logDir = Join-Path $scriptDir "logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir ("opening_{0:yyyyMMdd}.log" -f (Get-Date))
$outTmp = Join-Path $env:TEMP ("opening_out_{0}.log" -f $PID)
$errTmp = Join-Path $env:TEMP ("opening_err_{0}.log" -f $PID)

"[{0:yyyy-MM-dd HH:mm:ss}] start" -f (Get-Date) | Out-File -FilePath $log -Append -Encoding utf8

$code = 1
try {
    $py = (Get-Command py.exe -ErrorAction SilentlyContinue).Source
    if (-not $py) { $py = "py" }
    $scriptArgs = @("opening_sentiment.py")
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
