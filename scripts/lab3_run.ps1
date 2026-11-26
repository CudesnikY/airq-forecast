# ЛР3: увесь прогін одним скриптом (Windows PowerShell).
#   powershell -ExecutionPolicy Bypass -File scripts\lab3_run.ps1
# Піднімає PostgreSQL+pgvector, S3 (SeaweedFS), MLflow і vLLM, реєструє модель ЛР2,
# індексує корпус, проганяє оцінку і пакує результати в lab3_results.zip на робочому столі.
# Скрипт можна запускати повторно: кожен крок безпечно повторюється.

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [Text.Encoding]::UTF8
$env:PYTHONIOENCODING = "utf-8"
$env:PYTHONUTF8 = "1"
Set-Location (Split-Path $PSScriptRoot -Parent)
New-Item -ItemType Directory -Force reports\lab3 | Out-Null
Start-Transcript -Path reports\lab3\run_log.txt -Force | Out-Null

function Step($name, [scriptblock]$cmd) {
    Write-Host "`n=== $name ===" -ForegroundColor Cyan
    & $cmd
    if ($LASTEXITCODE -ne 0) { throw "Крок '$name' завершився з кодом $LASTEXITCODE" }
}

function WaitUrl($url, $minutes, $what) {
    $deadline = (Get-Date).AddMinutes($minutes)
    while ((Get-Date) -lt $deadline) {
        try { Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 $url | Out-Null; Write-Host "$what готовий"; return }
        catch { Start-Sleep -Seconds 10; Write-Host "чекаю $what..." }
    }
    throw "$what не відповів за $minutes хв"
}

try {
    Step "Коміт" { git log --oneline -1 }
    if (-not (Test-Path .env)) { Copy-Item .env.example .env }

    Step "Python-середовище" { uv sync --frozen --group rag }

    Step "PostgreSQL, S3, MLflow" { docker compose up -d --build postgres s3 s3-init mlflow }
    WaitUrl "http://localhost:5000/health" 10 "MLflow"
    Step "pgvector" { docker compose exec -T postgres psql -U postgres -d airq -c "CREATE EXTENSION IF NOT EXISTS vector;" }

    Step "Дані ЛР2 у S3" { uv run --env-file .env python scripts/seed_remote.py }
    Step "Модель ЛР2 у MLflow" { uv run --env-file .env python -m airq.train }

    Step "Корпус у S3" { uv run --env-file .env --group rag python scripts/seed_corpus.py --from "$HOME\Downloads" }

    Step "vLLM" { docker compose --profile llm up -d vllm }
    Write-Host "Перший старт завантажує модель (~5,5 ГБ), це може зайняти 10-30 хв."
    WaitUrl "http://localhost:8000/v1/models" 45 "vLLM"
    Step "Модель на сервері" { curl.exe -s http://localhost:8000/v1/models }

    Step "Індексація" { uv run --env-file .env --group rag python -m airq.rag.ingest }
    Step "Оцінка (top_k = 0, 1, 3, 5)" { uv run --env-file .env --group rag python -m airq.rag.evaluate ablation }
    Step "GPU" {
        docker compose exec -T vllm nvidia-smi --query-gpu=name,memory.used,memory.total,power.draw --format=csv |
            Tee-Object -FilePath reports\lab3\gpu.txt
    }
    docker compose logs vllm --tail 200 *> reports\lab3\vllm_log.txt

    Write-Host "`nГотово." -ForegroundColor Green
}
catch {
    Write-Host "`nПОМИЛКА: $_" -ForegroundColor Red
    docker compose ps *> reports\lab3\compose_ps.txt
    docker compose logs --tail 100 *> reports\lab3\compose_logs.txt
}
finally {
    Stop-Transcript | Out-Null
    $zip = Join-Path ([Environment]::GetFolderPath("Desktop")) "lab3_results.zip"
    Compress-Archive -Path reports\lab3\* -DestinationPath $zip -Force
    Write-Host "Результати й логи: $zip  -> надішліть цей файл" -ForegroundColor Yellow
}
