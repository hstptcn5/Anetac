$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
$Temp = Join-Path ([System.IO.Path]::GetTempPath()) ("anetac-demo-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $Temp | Out-Null
$AnetacProcess = $null
$ReceiverProcess = $null

try {
    Push-Location $Root
    go build -o (Join-Path $Temp "anetac.exe") ./cmd/anetac
    go build -o (Join-Path $Temp "producer.exe") ./examples/producer-go
    go build -o (Join-Path $Temp "receiver.exe") ./examples/receiver-go

    $Database = Join-Path $Temp "demo.db"
    $Config = Join-Path $Temp "anetac.yaml"
    @"
version: 1
database:
  path: $($Database -replace '\\','/')
  busy_timeout: 5s
  poll_interval: 100ms
  workers: 2
  batch_size: 2
  lease_duration: 7s
  max_payload_bytes: 1048576
  auto_init: false
server:
  listen: 127.0.0.1:18788
  shutdown_timeout: 5s
  api_key_env: ""
logging:
  level: info
  format: text
destinations:
  local-demo:
    url: http://127.0.0.1:19091/events
    timeout: 1s
    retry:
      max_attempts: 20
      base_delay: 100ms
      max_delay: 1s
      honor_retry_after: true
"@ | Set-Content -Path $Config -Encoding UTF8

    $Anetac = Join-Path $Temp "anetac.exe"
    $Producer = Join-Path $Temp "producer.exe"
    $Receiver = Join-Path $Temp "receiver.exe"
    & $Anetac init --db $Database
    $AnetacProcess = Start-Process $Anetac -ArgumentList @("serve", "--config", $Config) -PassThru
    & $Producer --db $Database --event-id evt_offline | Out-Null
    Start-Sleep -Milliseconds 400
    & $Anetac events show --config $Config evt_offline
    $ReceiverProcess = Start-Process $Receiver -ArgumentList @("--listen", "127.0.0.1:19091", "--mode", "success") -PassThru

    for ($i = 0; $i -lt 100; $i++) {
        $State = (& $Anetac events show --config $Config evt_offline | Out-String)
        if ($State -match '"status": "delivered"') { break }
        Start-Sleep -Milliseconds 100
    }
    if ($State -notmatch '"status": "delivered"') { throw "offline event was not delivered" }
    & $Anetac events show --config $Config evt_offline

    Stop-Process -Id $ReceiverProcess.Id -Force
    $ReceiverProcess.WaitForExit()
    $ReceiverProcess = Start-Process $Receiver -ArgumentList @("--listen", "127.0.0.1:19091", "--mode", "400") -PassThru
    & $Producer --db $Database --event-id evt_dead | Out-Null
    $State = ""
    for ($i = 0; $i -lt 100; $i++) {
        $State = (& $Anetac events show --config $Config evt_dead | Out-String)
        if ($State -match '"status": "dead"') { break }
        Start-Sleep -Milliseconds 100
    }
    if ($State -notmatch '"status": "dead"') { throw "permanent event did not become dead" }
    & $Anetac events list --config $Config --status dead

    Stop-Process -Id $ReceiverProcess.Id -Force
    $ReceiverProcess.WaitForExit()
    $ReceiverProcess = Start-Process $Receiver -ArgumentList @("--listen", "127.0.0.1:19091", "--mode", "success") -PassThru
    & $Anetac events replay --config $Config --yes evt_dead
    $State = ""
    for ($i = 0; $i -lt 100; $i++) {
        $State = (& $Anetac events show --config $Config evt_dead | Out-String)
        if ($State -match '"status": "delivered"') { break }
        Start-Sleep -Milliseconds 100
    }
    if ($State -notmatch '"status": "delivered"') { throw "replayed event was not delivered" }
    & $Anetac events show --config $Config evt_dead
    Write-Host "Anetac PowerShell demo completed successfully."
}
finally {
    if ($ReceiverProcess -and !$ReceiverProcess.HasExited) { Stop-Process -Id $ReceiverProcess.Id -Force }
    if ($AnetacProcess -and !$AnetacProcess.HasExited) { Stop-Process -Id $AnetacProcess.Id -Force }
    Pop-Location -ErrorAction SilentlyContinue
    Remove-Item -Recurse -Force $Temp -ErrorAction SilentlyContinue
}
