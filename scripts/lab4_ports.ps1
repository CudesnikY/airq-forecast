# Відкрити інтерфейси кластера ЛР4 на localhost (port-forward), поки вікно відкрите.
#   powershell -ExecutionPolicy Bypass -File scripts\lab4_ports.ps1
. (Join-Path $PSScriptRoot "lab4_common.ps1")
$script:Started = Get-Date
$ports = @(
    @("grafana", 3000, 3000, "Grafana (дашборд airq)"),
    @("prometheus", 9090, 9090, "Prometheus"),
    @("alertmanager", 9093, 9093, "Alertmanager"),
    @("pushgateway", 9091, 9091, "Pushgateway"),
    @("mlflow", 5000, 5000, "MLflow"),
    @("ml-api", 8080, 8080, "ML-сервіс (/docs)"),
    @("llm-api", 8081, 8080, "LLM-сервіс (/docs)")
)
try {
    foreach ($p in $ports) {
        PortForward $p[0] $p[1] $p[2] | Out-Null
        Write-Host ("{0,-28} http://localhost:{1}" -f $p[3], $p[1])
    }
    Read-Host "`nEnter закриває всі port-forward"
}
finally { Stop-Forwards }
