# ЛР4 однією командою, з чистого клону:
#   powershell -ExecutionPolicy Bypass -File scripts\lab4_up.ps1
#   pwsh scripts/lab4_up.ps1 -NoLLM          # без GPU: LLM-сервіс масштабується в 0
#
# Що робить: PostgreSQL і S3 у docker compose (+ vLLM, якщо не -NoLLM) -> Minikube ->
# збирає чотири образи з репозиторію -> Secret з .env -> kubectl apply -k . -> модель у
# реєстрі (навчає, якщо champion не має reference) -> чекає готовності подів ->
# smoke-запит до /predict (і /ask) -> kubectl get pods,svc. Час кожного кроку і загальний
# пишуться в reports/lab4/lab4_up.log. Повторний запуск безпечний.
param(
    [switch]$NoLLM,
    [switch]$SkipBuild,
    [int]$Cpus = 4,
    [string]$Memory = "6g"
)
. (Join-Path $PSScriptRoot "lab4_common.ps1")
$script:Started = Get-Date
Start-Transcript -Path (Join-Path $Reports "lab4_up.log") -Force | Out-Null

try {
    Step "Інструменти" {
        Need docker "Встановіть Docker Desktop."
        Need minikube "winget install Kubernetes.minikube"
        Need kubectl "winget install Kubernetes.kubectl"
        Need uv "https://docs.astral.sh/uv/getting-started/installation/"
        Need git "winget install Git.Git"
        docker info --format "Docker {{.ServerVersion}}, {{.MemTotal}} байт пам'яті для контейнерів"
        minikube version --short
        kubectl version --client
        git log --oneline -1
    }
    $vars = Load-DotEnv
    $commit = (git rev-parse --short HEAD).Trim()

    $groups = if ($NoLLM) { @() } else { @("--group", "rag") }
    Step "Python-середовище (uv.lock)" { uv sync --frozen @groups }

    Step "PostgreSQL і S3 (docker compose)" {
        docker compose up -d --build postgres s3 s3-init
        if ($LASTEXITCODE -ne 0) { return }
        # MLflow тепер у кластері; MLflow з ЛР2 займав би порт 5000, Airflow тут не потрібен
        Quiet { docker compose stop mlflow airflow }
        $global:LASTEXITCODE = 0
    }
    $deadline = (Get-Date).AddMinutes(3)
    do {
        Quiet { docker compose exec -T postgres pg_isready -U postgres }
        if ($LASTEXITCODE -eq 0) { break }
        Start-Sleep -Seconds 2
    } while ((Get-Date) -lt $deadline)
    if ($LASTEXITCODE -ne 0) { throw "PostgreSQL не піднявся за 3 хв" }
    docker compose exec -T postgres psql -U postgres -d airq -qc "CREATE EXTENSION IF NOT EXISTS vector;" | Out-Null

    if (-not $NoLLM) {
        Step "vLLM (GPU, поза кластером)" { docker compose --profile llm up -d vllm }
    }

    Step "Minikube" {
        Quiet { minikube -p $MkProfile status }
        if ($LASTEXITCODE -ne 0) {
            $global:LASTEXITCODE = 0
            minikube start -p $MkProfile --driver=docker --cpus=$Cpus --memory=$Memory
            if ($LASTEXITCODE -ne 0) { return }
        }
        kubectl config use-context $MkProfile | Out-Null
    }

    # адреса комп'ютера з боку кластера (на ній опубліковані порти docker compose)
    $hostIp = ((minikube -p $MkProfile ssh -- grep host.minikube.internal /etc/hosts) -split '\s+')[0].Trim()
    if (-not $hostIp) { $hostIp = "192.168.49.1" }
    Write-Host "host.minikube.internal = $hostIp"

    if (-not $SkipBuild) {
        Step "Образи (docker build у Docker Minikube)" {
            # docker-env спрямовує docker CLI на демон усередині Minikube: образи одразу там,
            # реєстр не потрібен (imagePullPolicy: Never)
            $saved = @{}
            foreach ($l in (minikube -p $MkProfile docker-env --shell powershell)) {
                if ($l -match '^\$Env:(\w+)\s*=\s*"(.*)"') {
                    $saved[$Matches[1]] = [Environment]::GetEnvironmentVariable($Matches[1])
                    Set-Item "env:$($Matches[1])" $Matches[2]
                }
            }
            try {
                $images = @(
                    @("airq/mlflow:lab4", "infra/mlflow.Dockerfile"),
                    @("airq/ml-api:lab4", "docker/ml.Dockerfile"),
                    @("airq/monitor:lab4", "docker/monitor.Dockerfile")
                )
                if (-not $NoLLM) { $images += , @("airq/llm-api:lab4", "docker/llm.Dockerfile") }
                foreach ($i in $images) {
                    Write-Host "--- docker build -t $($i[0]) -f $($i[1]) ."
                    docker build -t $i[0] -f $i[1] --build-arg "GIT_COMMIT=$commit" .
                    if ($LASTEXITCODE -ne 0) { throw "не зібрався $($i[0])" }
                }
                docker images "airq/*"
            }
            finally {
                foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k]) }
            }
        }
    }

    Step "Namespace і Secret з .env" {
        kubectl apply -f k8s/namespace.yaml
        $pg = EnvOr $vars "AIRQ_PG_PASSWORD" "airq"
        $ml = EnvOr $vars "MLFLOW_DB_PASSWORD" "mlflow"
        $secret = kubectl -n $NS create secret generic airq-secrets `
            "--from-literal=AIRQ_WAREHOUSE_URL=postgresql+psycopg2://airq:$pg@postgres:5432/airq" `
            "--from-literal=MLFLOW_BACKEND_URI=postgresql+psycopg2://mlflow:$ml@postgres:5432/mlflow" `
            "--from-literal=AWS_ACCESS_KEY_ID=$(EnvOr $vars 'AWS_ACCESS_KEY_ID' 'minioadmin')" `
            "--from-literal=AWS_SECRET_ACCESS_KEY=$(EnvOr $vars 'AWS_SECRET_ACCESS_KEY' 'minioadmin')" `
            "--from-literal=GRAFANA_ADMIN_PASSWORD=$(EnvOr $vars 'GRAFANA_ADMIN_PASSWORD' 'admin')" `
            --dry-run=client -o yaml
        $secret | kubectl apply -f -
        if ($LASTEXITCODE -ne 0) { return }

        # конфіг Alertmanager: chat_id у файлі, токен окремим ключем (bot_token_file)
        $tmp = Join-Path ([IO.Path]::GetTempPath()) "airq-am"
        New-Item -ItemType Directory -Force $tmp | Out-Null
        $amFile = Join-Path $tmp "alertmanager.yml"
        $tokFile = Join-Path $tmp "telegram_token"
        UvRun python scripts/render_alertmanager.py --out $amFile
        Write-Utf8 $tokFile (EnvOr $vars "TELEGRAM_BOT_TOKEN" "unset")
        $am = kubectl -n $NS create secret generic alertmanager-config `
            "--from-file=alertmanager.yml=$amFile" "--from-file=telegram_token=$tokFile" `
            --dry-run=client -o yaml
        Remove-Item -Recurse -Force $tmp
        $am | kubectl apply -f -
        if (-not (EnvOr $vars "TELEGRAM_CHAT_ID" "")) {
            Write-Host "УВАГА: TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID у .env не задані, сповіщення не дійдуть до людини" -ForegroundColor Yellow
        }
    }

    Step "kubectl apply -k ." {
        kubectl apply -k .
        if ($LASTEXITCODE -ne 0) { return }
        if ($hostIp -ne "192.168.49.1") {
            $txt = (Get-Content k8s/external-services.yaml -Raw -Encoding UTF8).Replace("192.168.49.1", $hostIp)
            $f = Join-Path ([IO.Path]::GetTempPath()) "airq-external.yaml"
            Write-Utf8 $f $txt
            Kc apply -f $f
        }
        if ($NoLLM) { Kc scale deploy/llm-api --replicas=0 }
        # після перезбирання образів з тим самим тегом поди треба перестворити
        if (-not $SkipBuild) { Kc rollout restart deploy/mlflow deploy/ml-api deploy/alert-hook | Out-Null
            if (-not $NoLLM) { Kc rollout restart deploy/llm-api | Out-Null } }
    }

    Step "MLflow у кластері" { Kc rollout status deploy/mlflow --timeout=600s }
    PortForward mlflow 5000 5000 | Out-Null
    $env:MLFLOW_TRACKING_URI = "http://localhost:5000"
    WaitUrl "http://localhost:5000/health" 2 "MLflow (port-forward)"

    Step "Модель у реєстрі" {
        UvRun python -m airq.registry has-reference
        if ($LASTEXITCODE -eq 0) { UvRun python -m airq.registry show; return }
        $global:LASTEXITCODE = 0
        Write-Host "у champion немає reference для моніторингу (або моделі ще немає): навчаю"
        UvRun dvc pull data/raw
        if ($LASTEXITCODE -ne 0) {
            Write-Host "у S3 ще немає даних: завантажую архів UCI і роблю dvc push"
            $global:LASTEXITCODE = 0
            UvRun python scripts/seed_remote.py
            if ($LASTEXITCODE -ne 0) { return }
        }
        UvRun python -m airq.train
        if ($LASTEXITCODE -ne 0) { return }
        UvRun python -m airq.registry show
    }

    if (-not $NoLLM) {
        Step "Індекс RAG" {
            UvRun --group rag python -c "from airq.rag import config, index, pipeline; print(pipeline.check_index(index.engine(), config.load()))"
            if ($LASTEXITCODE -eq 0) { return }
            $global:LASTEXITCODE = 0
            Write-Host "індексу немає або він з іншим конфігом: індексую корпус з DVC"
            UvRun --group rag dvc pull corpus/raw
            if ($LASTEXITCODE -ne 0) {
                Write-Host "корпусу немає в S3 (див. README, ЛР3: scripts/seed_corpus.py); llm-api не стане ready" -ForegroundColor Yellow
                $global:LASTEXITCODE = 0
                return
            }
            UvRun --group rag python -m airq.rag.ingest
        }
    }

    Step "Готовність подів" {
        $deps = @("ml-api", "prometheus", "pushgateway", "alertmanager", "grafana", "alert-hook")
        if (-not $NoLLM) { $deps += "llm-api" }
        foreach ($d in $deps) {
            $t = if ($d -eq "llm-api") { "900s" } else { "300s" }   # vLLM може ще вантажити ваги
            Kc rollout status "deploy/$d" "--timeout=$t"
            if ($LASTEXITCODE -ne 0) { Kc describe "deploy/$d"; Kc logs "deploy/$d" --tail=50; return }
        }
    }

    Step "Smoke-запит" {
        PortForward ml-api 8080 8080 | Out-Null
        WaitUrl "http://localhost:8080/health" 2 "ml-api"
        $body = Get-Content scripts/smoke_request.json -Raw -Encoding UTF8
        $pred = Invoke-RestMethod -Method Post -Uri http://localhost:8080/predict -ContentType "application/json" `
            -Headers @{ "X-Request-Source" = "smoke" } -Body $body
        $ver = Invoke-RestMethod http://localhost:8080/version
        $smoke = [ordered]@{ predict = $pred; version = $ver }
        if (-not $NoLLM) {
            PortForward llm-api 8081 8080 | Out-Null
            WaitUrl "http://localhost:8081/health" 2 "llm-api"
            $q = '{"question": "What is the WHO 2021 annual guideline level for PM2.5?"}'
            $smoke.ask = Invoke-RestMethod -Method Post -Uri http://localhost:8081/ask -ContentType "application/json" -Body $q
        }
        $json = $smoke | ConvertTo-Json -Depth 6
        Write-Utf8 (Join-Path $Reports "smoke.json") $json
        Write-Host $json
        Write-Host "прогноз: $($pred.station) на $($pred.forecast_date) = $($pred.pm25_forecast) мкг/м³, модель v$($pred.model_version)" -ForegroundColor Green
    }

    Step "kubectl get pods,svc" {
        $out = (Kc get pods,svc -o wide | Out-String)
        Write-Host $out
        Write-Utf8 (Join-Path $Reports "kubectl_get_pods_svc.txt") $out
        Kc get cronjob
    }

    $total = [int]((Get-Date) - $script:Started).TotalSeconds
    $msg = "Готово за $([math]::Floor($total / 60)) хв $($total % 60) с (збірка образів: $(-not $SkipBuild), LLM: $(-not $NoLLM))"
    Write-Utf8 (Join-Path $Reports "lab4_up_duration.txt") $msg
    Write-Host "`n$msg" -ForegroundColor Green
    Write-Host "Інтерфейси: powershell -ExecutionPolicy Bypass -File scripts\lab4_ports.ps1"
}
catch {
    $ErrorActionPreference = "Continue"
    Write-Host "`nПОМИЛКА: $_" -ForegroundColor Red
    Kc get pods,svc,jobs
    Kc get events --sort-by=.lastTimestamp | Select-Object -Last 30
    exit 1
}
finally {
    Stop-Forwards
    Stop-Transcript | Out-Null
}
