# ЛР4: демонстрації після scripts\lab4_up.ps1.
#   powershell -ExecutionPolicy Bypass -File scripts\lab4_demo.ps1                 # усе підряд
#   powershell -ExecutionPolicy Bypass -File scripts\lab4_demo.ps1 -Part promote   # лише просування
#   powershell -ExecutionPolicy Bypass -File scripts\lab4_demo.ps1 -Part drift     # лише дрейф
#
# promote: нова версія в реєстрі -> аліас champion на неї -> rollout restart -> /version
#          показує нову версію, ідентифікатор образу той самий (без перезбирання).
# drift:   вікно 1 без змін (baseline), вікно 2 зі зсувом -> CronJob бачить дрейф ->
#          Alertmanager шле в Telegram і в alert-hook -> Job перенавчання (stretch).
# Результати: reports/lab4/*, архів lab4_results.zip на робочому столі.
param(
    [ValidateSet("all", "promote", "drift")] [string]$Part = "all",
    [string]$ApprovedBy = "project owner"
)
. (Join-Path $PSScriptRoot "lab4_common.ps1")
$script:Started = Get-Date
Start-Transcript -Path (Join-Path $Reports "lab4_demo_$Part.log") -Force | Out-Null
$vars = Load-DotEnv
$env:MLFLOW_TRACKING_URI = "http://localhost:5000"

function MlImage { (Kc get pod -l app=ml-api -o 'jsonpath={.items[0].status.containerStatuses[0].imageID}') }

function Save-Json($name, $obj) {
    $j = $obj | ConvertTo-Json -Depth 10
    Write-Utf8 (Join-Path $Reports $name) $j
    return $j
}

function Prom($query) {
    $q = [uri]::EscapeDataString($query)
    (Rest "http://localhost:9090/api/v1/query?query=$q").data.result
}

function Wait-DriftJob([datetime]$after, [int]$minutes = 9) {
    # перший запуск CronJob, що стартував після $after і завершився успішно
    $deadline = (Get-Date).AddMinutes($minutes)
    while ((Get-Date) -lt $deadline) {
        $jobs = (Kc get jobs -l app=drift-monitor -o json | Out-String | ConvertFrom-Json).items
        $done = $jobs | Where-Object {
            $_.status.startTime -and ([datetime]$_.status.startTime).ToUniversalTime() -gt $after.ToUniversalTime() -and $_.status.succeeded -ge 1
        } | Sort-Object { [datetime]$_.status.startTime } | Select-Object -First 1
        if ($done) { return $done.metadata.name }
        Start-Sleep -Seconds 15
        Write-Host "чекаю запуск CronJob drift-monitor ($([int]($deadline - (Get-Date)).TotalSeconds) с лишилось)"
    }
    throw "CronJob drift-monitor не відпрацював за $minutes хв"
}

function Promote {
    Step "Просування нової версії без перезбирання образу" {
        # MLflow потрібен навчанню і реєстру на цьому комп'ютері
        PortForward mlflow 5000 5000 | Out-Null
        WaitUrl "http://localhost:5000/health" 2 "MLflow"
        $pfMl = PortForward ml-api 8080 8080
        WaitUrl "http://localhost:8080/health" 2 "ml-api"
        $before = Rest http://localhost:8080/version
        $imgBefore = MlImage
        Write-Host "до: модель v$($before.model_version), образ $imgBefore"

        UvRun python -m airq.train --alias challenger
        if ($LASTEXITCODE -ne 0) { return }
        UvRun python -m airq.registry promote --from challenger --to champion --by $ApprovedBy
        if ($LASTEXITCODE -ne 0) { return }

        Kc rollout restart deploy/ml-api
        Kc rollout status deploy/ml-api --timeout=300s
        # старий под зник разом зі своїм port-forward
        Stop-Process -Id $pfMl.Id -Force -ErrorAction SilentlyContinue
        PortForward ml-api 8080 8080 | Out-Null
        WaitUrl "http://localhost:8080/health" 2 "ml-api"
        $after = Rest http://localhost:8080/version
        $imgAfter = MlImage
        $body = Get-Content scripts/smoke_request.json -Raw -Encoding UTF8
        $pred = Rest http://localhost:8080/predict Post $body
        Write-Host "після: модель v$($after.model_version), образ $imgAfter"
        $same = $imgBefore -eq $imgAfter
        Save-Json "promotion.json" ([ordered]@{
            before = $before; after = $after; predict_after = $pred
            image_before = $imgBefore; image_after = $imgAfter; same_image = $same
        }) | Out-Null
        UvRun python -m airq.registry show | Tee-Object -Variable reg | Out-Null
        Write-Utf8 (Join-Path $Reports "registry.txt") ($reg | Out-String)
        if ($after.model_version -eq $before.model_version) { throw "версія не змінилась" }
        Write-Host "v$($before.model_version) -> v$($after.model_version), той самий образ: $same" -ForegroundColor Green
        Stop-Forwards
    }
}

function Drift {
    Step "Port-forward: ml-api, Prometheus, Alertmanager" {
        PortForward ml-api 8080 8080 | Out-Null
        PortForward prometheus 9090 9090 | Out-Null
        PortForward alertmanager 9093 9093 | Out-Null
        WaitUrl "http://localhost:8080/health" 2 "ml-api"
        WaitUrl "http://localhost:9090/-/ready" 2 "Prometheus"
        WaitUrl "http://localhost:9093/-/ready" 2 "Alertmanager"
    }

    Step "Вікно 1: рядки без змін (baseline)" {
        UvRun python scripts/replay.py --mode baseline --align
    }
    $j1 = Wait-DriftJob (Get-Date)
    Kc logs "job/$j1" | Tee-Object -Variable l1
    Write-Utf8 (Join-Path $Reports "drift_window1.log") ($l1 | Out-String)

    Step "Вікно 2: зсув (configs/monitoring.yaml, injection)" {
        UvRun python scripts/replay.py --mode shift --align
    }
    $j2 = Wait-DriftJob (Get-Date)
    Kc logs "job/$j2" | Tee-Object -Variable l2
    Write-Utf8 (Join-Path $Reports "drift_window2.log") ($l2 | Out-String)

    Step "Сповіщення в Alertmanager" {
        $deadline = (Get-Date).AddMinutes(3)
        $al = $null
        while ((Get-Date) -lt $deadline -and -not $al) {
            Start-Sleep -Seconds 10
            $al = Rest "http://localhost:9093/api/v2/alerts?filter=alertname%3D%22AirqInputDrift%22"
        }
        if (-not $al) { throw "AirqInputDrift не з'явився в Alertmanager за 3 хв" }
        Save-Json "alerts.json" $al | Write-Host
        Write-Host "Перевірте Telegram: має прийти повідомлення AirqInputDrift" -ForegroundColor Yellow
    }

    Step "Stretch: Job перенавчання, створений сповіщенням" {
        $deadline = (Get-Date).AddMinutes(10)
        $job = $null
        while ((Get-Date) -lt $deadline) {
            $jobs = (Kc get jobs -l trigger=alert -o json | Out-String | ConvertFrom-Json).items |
                Sort-Object { [datetime]$_.metadata.creationTimestamp } -Descending
            $job = $jobs | Select-Object -First 1
            if ($job -and ($job.status.succeeded -ge 1 -or $job.status.failed -ge 1)) { break }
            Start-Sleep -Seconds 15
            Write-Host "чекаю Job перенавчання..."
        }
        if (-not $job) { throw "alert-hook не створив Job" }
        $n = $job.metadata.name
        Kc get jobs -l trigger=alert -o wide | Tee-Object -Variable jl
        Kc logs "job/$n" | Tee-Object -Variable rl
        Kc logs deploy/alert-hook --tail=50 | Tee-Object -Variable hl | Out-Null
        Write-Utf8 (Join-Path $Reports "retrain_jobs.txt") ($jl | Out-String)
        Write-Utf8 (Join-Path $Reports "retrain.log") ($rl | Out-String)
        Write-Utf8 (Join-Path $Reports "alert_hook.log") ($hl | Out-String)
        Kc get job $n -o yaml | Out-String | ForEach-Object { Write-Utf8 (Join-Path $Reports "retrain_job.yaml") $_ }
    }

    Step "Ряди Prometheus за останню годину" {
        $end = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        $start = $end - 3600
        $res = [ordered]@{}
        foreach ($q in @('airq_drift_score{feature="pm25_mean"}', 'airq_drift_share_drifted_columns',
                         'airq_window_mae', 'sum(rate(airq_requests_total{endpoint="/predict"}[1m]))')) {
            $e = [uri]::EscapeDataString($q)
            $res[$q] = (Rest "http://localhost:9090/api/v1/query_range?query=$e&start=$start&end=$end&step=30").data.result
        }
        Save-Json "prometheus_range.json" $res | Out-Null
        foreach ($r in (Prom 'airq_drift_score{feature="pm25_mean"}')) { Write-Host "зараз pm25_mean: $($r.value[1])" }
    }
}

try {
    if ($Part -in @("all", "promote")) { Promote }
    if ($Part -in @("all", "drift")) { Drift }
    Step "Стан кластера" {
        $o = (Kc get 'pods,svc,cronjob,jobs' -o wide | Out-String)
        Write-Host $o
        Write-Utf8 (Join-Path $Reports "kubectl_after_demo.txt") $o
    }
    if ($Part -in @("all", "drift")) {
        PortForward grafana 3000 3000 | Out-Null
        Write-Host "`nGrafana: http://localhost:3000 (дашборд airq: сервіси і дрейф). Зробіть скріншот," -ForegroundColor Yellow
        Write-Host "на якому видно обидва вікна: крок метрики дрейфу і два сплески запитів. Збережіть його" -ForegroundColor Yellow
        Write-Host "як reports\lab4\grafana.png, а скріншот повідомлення з Telegram як reports\lab4\telegram.png." -ForegroundColor Yellow
        Read-Host "Після скріншотів натисніть Enter"
    }
}
catch {
    $ErrorActionPreference = "Continue"
    Write-Host "`nПОМИЛКА: $_" -ForegroundColor Red
    Kc get 'pods,jobs'
}
finally {
    Stop-Forwards
    Stop-Transcript | Out-Null
    $desk = [Environment]::GetFolderPath("Desktop")
    if (-not $desk) { $desk = $Root }
    $zip = Join-Path $desk "lab4_results.zip"
    Compress-Archive -Path (Join-Path $Reports "*") -DestinationPath $zip -Force
    Write-Host "Результати й логи: $zip  -> надішліть цей файл" -ForegroundColor Yellow
}
