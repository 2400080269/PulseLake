param(
    [Parameter(Position = 0)]
    [ValidateSet("up", "down", "reset", "health", "logs", "spark-up", "topics", "help")]
    [string]$Command = "up"
)

Set-StrictMode -Version Latest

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
    Assert-DockerReady
    Initialize-Workspace
    Write-Info "Starting optional Dockerized Spark 3.5.5 runner alongside Redpanda..."
    docker compose --profile spark up -d
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[PulseLake] ERROR: Failed to start spark profile." -ForegroundColor Red
        exit $LASTEXITCODE
    }
    Wait-RedpandaHealthy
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
    Write-Host "PulseLake Infrastructure CLI (Windows PowerShell)" -ForegroundColor Cyan
    Write-Host "Usage: .\run.ps1 <command>"
    Write-Host ""
    Write-Host "Commands:"
    Write-Host "  up        Start Redpanda + Redpanda Console and wait for healthy broker (default)"
    Write-Host "  spark-up  Start Redpanda + Console + Spark 3.5.5 Docker runner"
    Write-Host "  topics    Create/verify the 'ecommerce_events' Kafka topic"
    Write-Host "  health    Check Docker containers, Redpanda cluster health, topics, and Console UI"
    Write-Host "  logs      Tail Redpanda and Console logs"
    Write-Host "  down      Stop all PulseLake containers"
    Write-Host "  reset     Stop all containers and remove Docker volumes"
    Write-Host "  help      Show this help text"
}

switch ($Command) {
    "up"       { Invoke-Up }
    "spark-up" { Invoke-SparkUp }
    "topics"   { Invoke-Topics }
    "health"   { Invoke-Health }
    "logs"     { Invoke-Logs }
    "down"     { Invoke-Down }
    "reset"    { Invoke-Reset }
    "help"     { Show-Help }
}
