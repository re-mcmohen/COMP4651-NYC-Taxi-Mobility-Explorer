param(
    [ValidateSet('bootstrap','setup','start','stop','status','etl','test','benchmark')]
    [string]$Action = 'start',
    [string]$Dataset = 'yellow-2024-01-full',
    [double]$Fraction = 1.0
)
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $projectRoot
$env:PYTHONPATH = $projectRoot
$env:PYTHONUTF8 = '1'
$env:TMP = Join-Path $projectRoot '.runtime/tmp'
$env:TEMP = $env:TMP
$env:PIP_CACHE_DIR = Join-Path $projectRoot '.cache/pip'
$py = Join-Path $projectRoot '.venv/Scripts/python.exe'
function Run-Python {
    & $py @args
    if ($LASTEXITCODE -ne 0) { throw "Python command failed (exit $LASTEXITCODE)" }
}
switch ($Action) {
    'bootstrap' { & python scripts/bootstrap_windows.py; if ($LASTEXITCODE -ne 0) { throw 'Bootstrap failed' } }
    'setup' {
        Run-Python -m scripts.local_services db start
        Run-Python -m scripts.download_data
        Run-Python -m scripts.import_zones
    }
    'start' { Run-Python -m scripts.local_services db start; Run-Python -m scripts.local_services app start }
    'stop' { Run-Python -m scripts.local_services app stop; Run-Python -m scripts.local_services db stop }
    'status' { Run-Python -m scripts.local_services db status }
    'etl' { Run-Python -m etl.run_pipeline --dataset $Dataset --fraction $Fraction }
    'test' { Run-Python -m pytest -q }
    'benchmark' { Run-Python -m benchmarks.run_all }
}
