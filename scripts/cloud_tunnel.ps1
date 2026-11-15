param(
    [string]$ControlAddress = '54.209.199.224',
    [string]$ControlPrivateAddress = '172.31.36.121',
    [switch]$Stop
)
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $projectRoot
$runtimeDirectory = Join-Path $projectRoot '.runtime\ssh'
$statePath = Join-Path $runtimeDirectory 'tunnel.json'
$existingTunnel = $null
if (Test-Path -LiteralPath $statePath) {
    $savedState = Get-Content -LiteralPath $statePath -Raw | ConvertFrom-Json
    $candidate = Get-CimInstance Win32_Process -Filter "ProcessId=$($savedState.pid)"
    if ($candidate -and $candidate.Name -eq 'ssh.exe' -and $candidate.CommandLine -like '*18501*' -and $candidate.CommandLine -like "*$($savedState.control_ip)*") { $existingTunnel = $candidate }
}
if ($Stop) {
    if ($existingTunnel) { Stop-Process -Id $existingTunnel.ProcessId }
    Write-Output 'Project SSH tunnel stopped.'
    return
}
if ($existingTunnel -and $savedState.control_ip -eq $ControlAddress -and $savedState.compression) {
    Write-Output 'Cloud app: http://127.0.0.1:18501'
    Write-Output 'Spark master: http://127.0.0.1:18080'
    return
}
if ($existingTunnel) { Stop-Process -Id $existingTunnel.ProcessId }
if (-not (Test-Path -LiteralPath (Join-Path $runtimeDirectory 'taxi-lab.pem'))) { throw 'Place the authorized taxi-lab.pem in .runtime\ssh first.' }
$sshArguments = @('-C','-F','none','-i','.runtime/ssh/taxi-lab.pem',
    '-o','UserKnownHostsFile=.runtime/ssh/known_hosts','-o','StrictHostKeyChecking=accept-new',
    '-o','BatchMode=yes','-o','ExitOnForwardFailure=yes','-o','ServerAliveInterval=15',
    '-o','ServerAliveCountMax=4','-N','-L','127.0.0.1:18501:127.0.0.1:8501',
    '-L',"127.0.0.1:18080:${ControlPrivateAddress}:8080","ubuntu@$ControlAddress")
$process = Start-Process -FilePath 'C:\Windows\System32\OpenSSH\ssh.exe' -ArgumentList $sshArguments -WorkingDirectory $projectRoot -WindowStyle Hidden -RedirectStandardError (Join-Path $runtimeDirectory 'tunnel-stderr.log') -RedirectStandardOutput (Join-Path $runtimeDirectory 'tunnel-stdout.log') -PassThru
@{pid=$process.Id;control_ip=$ControlAddress;app_port=18501;master_port=18080;compression=$true} | ConvertTo-Json | Set-Content -LiteralPath $statePath -Encoding utf8
Start-Sleep -Milliseconds 700
$process.Refresh()
if ($process.HasExited) { throw 'SSH exited; check .runtime\ssh\tunnel-stderr.log and EC2 state.' }
Write-Output 'Cloud app: http://127.0.0.1:18501'
Write-Output 'Spark master: http://127.0.0.1:18080'
