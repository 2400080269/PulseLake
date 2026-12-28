param(
    [Parameter(Position = 0)]
    [ValidateSet(
        "up", "down", "reset", "health", "logs", "spark-up", "topics",
        "producer", "bronze", "silver", "gold",
        "api", "dashboard", "benchmark", "test", "lint", "help"
    )]
    [string]$Command = "up",

    [switch]$Local,
    [switch]$LocalFile,
    [switch]$LocalSource,
    [switch]$Once,
    [double]$Rate = 5,
    [int]$MaxEvents = 0,
    [int]$TriggerSeconds = 5
)

Set-StrictMode -Version Latest

$SparkPackages = "io.delta:delta-spark_2.12:3.3.2,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"

function Write-Info {
    param([string]$Message)
    Write-Host "[PulseLake] $Message" -ForegroundColor Cyan
}

function Write-Success {
    param([string]$Message)
    Write-Host "[PulseLake] $Message" -ForegroundColor Green
}

function Write-Warn {
    param([string]$Message)
    Write-Host "[PulseLake] $Message" -ForegroundColor Yellow
}

function Assert-DockerReady {
    $dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
    if (-not $dockerCmd) {
        Write-Host "[PulseLake] ERROR: 'docker' was not found on PATH." -ForegroundColor Red
        Write-Host "Install Docker Desktop (with WSL2 backend) or add docker.exe to PATH, then retry." -ForegroundColor Yellow
        exit 1
    }

    docker info *> $null
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[PulseLake] ERROR: Docker daemon is not running." -ForegroundColor Red
        Write-Host "Start Docker Desktop and wait until the engine is ready, then retry." -ForegroundColor Yellow
        exit 1
    }
}

function Get-PythonExe {
    if (Test-Path ".venv\Scripts\python.exe") {
        return ".venv\Scripts\python.exe"
    }
    $pyCmd = Get-Command python -ErrorAction SilentlyContinue
    if ($pyCmd) {
        return "python"
    }
    Write-Host "[PulseLake] ERROR: Python executable not found (.venv or PATH)." -ForegroundColor Red
    Write-Host "Create a Python 3.11/3.12 venv and install requirements.txt first." -ForegroundColor Yellow
    exit 1
}

function Initialize-Workspace {
    $dirs = @(
        "data\delta",
        "data\checkpoints",
        "data\local_events"
    )
    foreach ($dir in $dirs) {
        if (-not (Test-Path $dir)) {
            New-Item -ItemType Directory -Path $dir -Force | Out-Null
            Write-Info "Created directory: $dir"
        }
    }

    if (-not (Test-Path ".env") -and (Test-Path ".env.example")) {
        Copy-Item ".env.example" ".env"
        Write-Info "Created .env from .env.example"
    }
}

function Wait-RedpandaHealthy {
    param([int]$TimeoutSeconds = 45)
    Write-Info "Waiting for Redpanda broker healthcheck (timeout: ${TimeoutSeconds}s)..."
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)

    while ((Get-Date) -lt $deadline) {
        $healthOut = docker exec pulselake-redpanda rpk cluster health 2>$null | Out-String
        if ($LASTEXITCODE -eq 0 -and ($healthOut -match "Healthy:\s+true")) {
            Write-Success "Redpanda cluster is healthy."
            return
        }
        Start-Sleep -Seconds 2
    }

    Write-Warn "Timed out waiting for Redpanda healthcheck. Run '.\run.ps1 logs' to inspect container logs."
    exit 1
}

function Ensure-SparkContainer {
    Assert-DockerReady
    Initialize-Workspace
    $running = docker ps --filter "name=pulselake-spark" --format "{{.Names}}" 2>$null | Out-String
    if ($running -notmatch "pulselake-spark") {
        Write-Info "Starting pulselake-spark container..."
        docker compose --profile spark up -d
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[PulseLake] ERROR: Failed to start spark profile." -ForegroundColor Red
            exit $LASTEXITCODE
        }
        Wait-RedpandaHealthy
    }
}

function Invoke-Up {
    Assert-DockerReady
    Initialize-Workspace
    Write-Info "Starting Redpanda and Redpanda Console..."
    docker compose up -d
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[PulseLake] ERROR: docker compose up failed." -ForegroundColor Red
        exit $LASTEXITCODE
    }

    Wait-RedpandaHealthy
    Write-Success "PulseLake Phase 1 infrastructure is ready:"
    Write-Host "  - Kafka Bootstrap (Host)   : localhost:19092"
    Write-Host "  - Kafka Bootstrap (Docker) : redpanda:9092"
    Write-Host "  - Redpanda Console UI      : http://localhost:8080"
    Write-Host "  - Redpanda Admin API       : http://localhost:9644"
}

function Invoke-SparkUp {
    Ensure-SparkContainer
    Write-Success "Spark runner container (pulselake-spark) is up."
}

function Invoke-Topics {
    Assert-DockerReady
    Write-Info "Ensuring topic 'ecommerce_events' exists (3 partitions, RF=1)..."
    $existing = docker exec pulselake-redpanda rpk topic list 2>$null | Out-String
    if ($existing -notmatch "\becommerce_events\b") {
        docker exec pulselake-redpanda rpk topic create ecommerce_events -p 3 -r 1
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[PulseLake] ERROR: Failed to create topic 'ecommerce_events'." -ForegroundColor Red
            exit $LASTEXITCODE
        }
    } else {
        Write-Info "Topic 'ecommerce_events' already exists."
    }
    docker exec pulselake-redpanda rpk topic list
}

function Invoke-Health {
    Assert-DockerReady
    Write-Info "Container status:"
    docker compose --profile spark ps
    Write-Host ""

    Write-Info "Redpanda cluster health:"
    docker exec pulselake-redpanda rpk cluster health
    if ($LASTEXITCODE -ne 0) {
        Write-Warn "Redpanda health check failed. Is infra running? Try '.\run.ps1 up'."
        exit 1
    }

    Write-Host ""
    Write-Info "Kafka topics:"
    docker exec pulselake-redpanda rpk topic list

    Write-Host ""
    Write-Info "Checking Redpanda Console (http://localhost:8080)..."
    try {
        $resp = Invoke-WebRequest -Uri "http://localhost:8080" -UseBasicParsing -TimeoutSec 5
        Write-Success "Redpanda Console HTTP $($resp.StatusCode) OK"
    } catch {
        Write-Warn "Redpanda Console not reachable on http://localhost:8080: $($_.Exception.Message)"
        exit 1
    }
}

function Invoke-Producer {
    Initialize-Workspace
    $py = Get-PythonExe
    $argsList = @("-m", "producer.event_generator", "--rate", "$Rate")
    if ($LocalFile) {
        $argsList += "--local-file"
    }
    if ($MaxEvents -gt 0) {
        $argsList += @("--max-events", "$MaxEvents")
    }
    Write-Info "Running event producer: $py $($argsList -join ' ')"
    & $py @argsList
    exit $LASTEXITCODE
}

function Invoke-SparkJob {
    param([string]$ScriptName, [string[]]$ExtraArgs = @())

    $jobArgs = @("--trigger-seconds", "$TriggerSeconds") + $ExtraArgs
    if ($Once) {
        $jobArgs += "--once"
    }

    if ($Local) {
        $py = Get-PythonExe
        $moduleName = "spark_jobs." + ($ScriptName -replace "\.py$", "")
        Write-Info "Running local Spark job: $py -m $moduleName $($jobArgs -join ' ')"
        & $py -m $moduleName @jobArgs
        exit $LASTEXITCODE
    }

    Ensure-SparkContainer
    $containerScript = "/opt/pulselake/spark_jobs/$ScriptName"
    Write-Info "Submitting Spark job in Docker: $containerScript $($jobArgs -join ' ')"
    docker exec pulselake-spark /opt/spark/bin/spark-submit `
        --packages $SparkPackages `
        $containerScript @jobArgs
    exit $LASTEXITCODE
}

function Invoke-Api {
    Initialize-Workspace
    $py = Get-PythonExe
    Write-Info "Starting FastAPI backend at http://localhost:8000 ..."
    & $py -m uvicorn api.main:app --host 0.0.0.0 --port 8000 --reload
    exit $LASTEXITCODE
}

function Invoke-Dashboard {
    $py = Get-PythonExe
    Write-Info "Starting Streamlit dashboard at http://localhost:8501 ..."
    & $py -m streamlit run dashboard/app.py --server.port 8501
    exit $LASTEXITCODE
}

function Invoke-Benchmark {
    $py = Get-PythonExe
    Write-Info "Running PulseLake performance benchmarks..."
    & $py scripts/benchmark.py
    exit $LASTEXITCODE
}

function Invoke-Test {
    $py = Get-PythonExe
    Write-Info "Running pytest suite..."
    & $py -m pytest
    exit $LASTEXITCODE
}

function Invoke-Lint {
    $py = Get-PythonExe
    Write-Info "Running ruff linter..."
    & $py -m ruff check .
    exit $LASTEXITCODE
}

function Invoke-Down {
    Assert-DockerReady
    Write-Info "Stopping PulseLake containers..."
    docker compose --profile spark down
}

function Invoke-Reset {
    Assert-DockerReady
    Write-Warn "Stopping PulseLake containers and deleting Docker volumes..."
    docker compose --profile spark down -v
}

function Invoke-Logs {
    Assert-DockerReady
    docker compose logs -f --tail=100
}

function Show-Help {
    Write-Host "PulseLake CLI (Windows PowerShell)" -ForegroundColor Cyan
    Write-Host "Usage: .\run.ps1 <command> [options]"
    Write-Host ""
    Write-Host "Infrastructure Commands:"
    Write-Host "  up          Start Redpanda + Redpanda Console (default)"
    Write-Host "  spark-up    Start Redpanda + Console + Spark 3.5.5 Docker runner"
    Write-Host "  topics      Create/verify the 'ecommerce_events' Kafka topic"
    Write-Host "  health      Check containers, Redpanda health, topics, and Console UI"
    Write-Host "  logs        Tail Redpanda and Console logs"
    Write-Host "  down        Stop all containers"
    Write-Host "  reset       Stop all containers and delete Docker volumes"
    Write-Host ""
    Write-Host "Pipeline & App Commands:"
    Write-Host "  producer    Stream e-commerce events (-LocalFile, -Rate 5, -MaxEvents 100)"
    Write-Host "  bronze      Run Bronze ingestion in Docker Spark (-Local, -LocalSource, -Once)"
    Write-Host "  silver      Run Silver + Quarantine in Docker Spark (-Local, -Once)"
    Write-Host "  gold        Run Gold 1-min aggregations in Docker Spark (-Local, -Once)"
    Write-Host "  api         Start FastAPI + DuckDB server on http://localhost:8000"
    Write-Host "  dashboard   Start Streamlit dark-mode UI on http://localhost:8501"
    Write-Host "  benchmark   Run producer, Medallion, and DuckDB API benchmarks"
    Write-Host "  test        Run pytest suite"
    Write-Host "  lint        Run ruff check ."
    Write-Host "  help        Show this help text"
}

switch ($Command) {
    "up"        { Invoke-Up }
    "spark-up"  { Invoke-SparkUp }
    "topics"    { Invoke-Topics }
    "health"    { Invoke-Health }
    "logs"      { Invoke-Logs }
    "down"      { Invoke-Down }
    "reset"     { Invoke-Reset }
    "producer"  { Invoke-Producer }
    "bronze"    {
        $extra = @("--source-mode", $(if ($LocalSource) { "local" } else { "kafka" }))
        Invoke-SparkJob -ScriptName "bronze_ingest.py" -ExtraArgs $extra
    }
    "silver"    { Invoke-SparkJob -ScriptName "silver_transform.py" }
    "gold"      { Invoke-SparkJob -ScriptName "gold_aggregations.py" }
    "api"       { Invoke-Api }
    "dashboard" { Invoke-Dashboard }
    "benchmark" { Invoke-Benchmark }
    "test"      { Invoke-Test }
    "lint"      { Invoke-Lint }
    "help"      { Show-Help }
}
