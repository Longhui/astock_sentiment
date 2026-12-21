# 每日定时运行：爬坡选股并发邮件
# 由 Windows 计划任务 StockScreenerDaily830 每天 08:30 调用
$ErrorActionPreference = "Continue"
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $scriptDir

# 保证 Python 输出中文时按 UTF-8 写出
$env:PYTHONIOENCODING = "utf-8"
$env:PYTHONUTF8 = "1"

$logDir = Join-Path $scriptDir "logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir ("screener_{0:yyyyMMdd}.log" -f (Get-Date))
$outTmp = Join-Path $env:TEMP ("screener_out_{0}.log" -f $PID)
$errTmp = Join-Path $env:TEMP ("screener_err_{0}.log" -f $PID)

"[{0:yyyy-MM-dd HH:mm:ss}] start" -f (Get-Date) | Out-File -FilePath $log -Append -Encoding utf8

$code = 1
try {
    $py = (Get-Command py.exe -ErrorAction SilentlyContinue).Source
    if (-not $py) { $py = "py" }
    # 选股参数：显式传参，锁定最新规则口径（脚本默认值变化不影响本任务）
    # 距120日高点>90% + 台阶向上&回调(±1%容差) + 站上MA60 + 爬坡: 30日对数R²>0.3、MA60 20日变化率>=-0.3%
    # + 近20日均换手 >3% + 综合评分(含多头排列分、换手趋势分)>70 + 总市值50-200亿
    # + --with-energy: 用 stock_energy 做趋势能量评级，邮件按能量由强到弱排序
    $screenArgs = @(
        "stock_screener.py",
        "--high-window", "120",
        "--c3-mode", "stair",
        "--c3-tolerance", "0.01",
        "--r2-min", "0.3",
        "--r2-window", "30",
        "--ma60-slope-min", "-0.3",
        "--min-turnover", "3",
        "--max-turnover", "0",
        "--min-score", "70",
        "--min-mv", "50",
        "--max-mv", "200",
        "--with-energy",
        "--energy-support-window", "30"
    )
    $proc = Start-Process -FilePath $py -ArgumentList $screenArgs `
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
