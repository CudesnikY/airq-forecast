# Спільні функції для скриптів ЛР4 (підключаються через ". scripts\lab4_common.ps1").
# Працює у Windows PowerShell 5.1 і в PowerShell 7 (Windows, Linux, macOS).

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [Text.Encoding]::UTF8
$env:PYTHONIOENCODING = "utf-8"
$env:PYTHONUTF8 = "1"
$env:MLFLOW_DISABLE_TELEMETRY = "true"
$env:DO_NOT_TRACK = "true"

$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
$NS = "airq"
$MkProfile = if ($env:AIRQ_MINIKUBE_PROFILE) { $env:AIRQ_MINIKUBE_PROFILE } else { "airq" }
$Reports = Join-Path (Join-Path $Root "reports") "lab4"
New-Item -ItemType Directory -Force $Reports | Out-Null
$OnWindows = ($PSVersionTable.PSEdition -eq "Desktop") -or $IsWindows
$Utf8 = New-Object System.Text.UTF8Encoding $false
$script:Forwards = @()

function Step($name, [scriptblock]$cmd) {
    $t = [int]((Get-Date) - $script:Started).TotalSeconds
    Write-Host "`n=== $name  [$t с] ===" -ForegroundColor Cyan
    $global:LASTEXITCODE = 0
    & $cmd
    if ($LASTEXITCODE -ne 0) { throw "Крок '$name' завершився з кодом $LASTEXITCODE" }
}

function Need($cmd, $hint) {
    if (-not (Get-Command $cmd -ErrorAction SilentlyContinue)) { throw "Не знайдено '$cmd'. $hint" }
}

function Load-DotEnv {
    if (-not (Test-Path .env)) {
        Copy-Item .env.example .env
        Write-Host "створено .env з .env.example (локальні паролі за замовчуванням)"
    }
    $vars = @{}
    foreach ($line in Get-Content .env -Encoding UTF8) {
        if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$') {
            $k = $Matches[1]; $v = $Matches[2].Trim()
            if ($v -match '^"(.*)"$') { $v = $Matches[1] }
            $vars[$k] = $v
            Set-Item -Path "env:$k" -Value $v
        }
    }
    return $vars
}

function EnvOr($vars, $key, $default) {
    if ($vars.ContainsKey($key) -and $vars[$key]) { return $vars[$key] }
    return $default
}

function Write-Utf8($path, $text) { [IO.File]::WriteAllText($path, $text, $Utf8) }

function WaitUrl($url, $minutes, $what) {
    $deadline = (Get-Date).AddMinutes($minutes)
    while ((Get-Date) -lt $deadline) {
        try { Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 $url | Out-Null; Write-Host "$what відповідає"; return }
        catch { Start-Sleep -Seconds 5 }
    }
    throw "$what не відповів за $minutes хв ($url)"
}

function Kc { & kubectl -n $NS @args }

# HTTP-запит з JSON у UTF-8 в обидва боки. Invoke-RestMethod у Windows PowerShell 5.1 читає
# відповідь без charset як ISO-8859-1, і "мкг/м³" перетворюється на "Âµg/mÂ³".
function Rest($uri, $method = "Get", $body = $null, $headers = @{}) {
    $p = @{ Uri = $uri; Method = $method; UseBasicParsing = $true; Headers = $headers }
    if ($body) { $p.Body = [Text.Encoding]::UTF8.GetBytes($body); $p.ContentType = "application/json; charset=utf-8" }
    $r = Invoke-WebRequest @p
    return ([Text.Encoding]::UTF8.GetString($r.RawContentStream.ToArray()) | ConvertFrom-Json)
}

# Нативна команда без виводу. У Windows PowerShell 5.1 перенаправлення stderr (2>) при
# ErrorActionPreference=Stop перетворює будь-який рядок stderr на помилку, тому тут Continue.
# Код виходу лишається в $LASTEXITCODE.
function Quiet([scriptblock]$b) {
    $old = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try { & $b 2>&1 | Out-Null } finally { $ErrorActionPreference = $old }
}

function PortForward($svc, $local, $remote) {
    # kubectl port-forward у фоні; зупиняється в Stop-Forwards
    $a = @("-n", $NS, "port-forward", "svc/$svc", "${local}:${remote}")
    if ($OnWindows) {
        $p = Start-Process kubectl -ArgumentList $a -WindowStyle Hidden -PassThru
    } else {
        $p = Start-Process kubectl -ArgumentList $a -PassThru `
            -RedirectStandardOutput (Join-Path $Reports "pf-$svc.log") `
            -RedirectStandardError (Join-Path $Reports "pf-$svc.err")
    }
    $script:Forwards += $p
    return $p
}

function Stop-Forwards {
    foreach ($p in $script:Forwards) { if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue } }
    $script:Forwards = @()
}

function UvRun { & uv run --frozen @args }
