<#
start-all.ps1

Starts development services in separate PowerShell windows:
- FastAPI (uvicorn)
- Celery worker
- optional Celery beat
- optional Flower
#>

param(
    [switch]$StartBeat,
    [switch]$StartFlower,
    [string]$Pool = "threads",
    [int]$Concurrency = 4
)

Set-StrictMode -Version Latest

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Definition
$VenvActivate = Join-Path $ScriptDir "myenv\Scripts\Activate.ps1"

if (-not (Test-Path $VenvActivate)) {
    Write-Error "Virtual environment not found: $VenvActivate"
    exit 1
}

function Start-ServiceWindow($title, $command, $workingDir = $ScriptDir) {
    $psCommand = "& '{0}'; Set-Location -Path '{1}'; {2}" -f $VenvActivate, $workingDir, $command

    if (Get-Command pwsh -ErrorAction SilentlyContinue) {
        Start-Process -FilePath pwsh -ArgumentList @("-NoExit", "-Command", $psCommand) -WorkingDirectory $workingDir
    }
    else {
        Start-Process -FilePath powershell -ArgumentList @("-NoExit", "-Command", $psCommand) -WorkingDirectory $workingDir
    }

    Write-Host "Started $title"
}

$uvicornCmd = "python -m uvicorn api:app --reload --host 0.0.0.0 --port 8000"
$poolArg = if ($Pool) { "--pool=$Pool" } else { "" }
$concurrencyArg = ""
if ($Pool -ne "solo" -and $Concurrency -gt 0) {
    $concurrencyArg = "--concurrency=$Concurrency"
}

$celeryWorkerCmd = "python -m celery -A celery_app worker --loglevel=info $poolArg $concurrencyArg"
$celeryBeatCmd = "python -m celery -A celery_app beat --loglevel=info"
$flowerCmd = "python -m celery -A celery_app flower --address=127.0.0.1 --port=5555"

Start-ServiceWindow -title "Uvicorn (FastAPI)" -command $uvicornCmd
Start-ServiceWindow -title "Celery Worker" -command $celeryWorkerCmd

if ($StartBeat) {
    Start-ServiceWindow -title "Celery Beat" -command $celeryBeatCmd
}

if ($StartFlower) {
    Start-ServiceWindow -title "Flower" -command $flowerCmd
}

Write-Host "Startup commands issued. Check opened windows for logs."
