# Run elevated. Installs GPU workers as boot tasks that own their python process
# directly: no .cmd wrapper and no time limit. On a time limit the scheduler ends
# only the wrapper and leaves python holding the port and the GPU.
#
# Workers is a JSON file: [{ "Task", "Port", "Execute", "Arguments", "Folder", "Owner" }]
# Owner is a regex the command line of the process now on that port must match.
# Retire is a list of ports whose old service (same check) is stopped for good.
param(
  [Parameter(Mandatory)][string]$Workers,
  [int[]]$Retire = @(),
  [string]$RetireOwner = '',
  [Parameter(Mandatory)][string]$Log
)
$ErrorActionPreference = 'Stop'

function Get-Listener([int]$Port) {
  Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue | Select-Object -First 1
}

function Stop-PortOwner([int]$Port, [string]$Owner) {
  $listener = Get-Listener $Port
  if (-not $listener) { return }
  $process = Get-CimInstance Win32_Process -Filter "ProcessId=$($listener.OwningProcess)"
  if ($process.CommandLine -notmatch $Owner) { throw "port $Port belongs to something else: $($process.Name)" }
  # Take the launcher too, or it starts the worker again.
  while ($true) {
    $parent = Get-CimInstance Win32_Process -Filter "ProcessId=$($process.ParentProcessId)"
    if (-not $parent -or $parent.CreationDate -gt $process.CreationDate -or $parent.CommandLine -notmatch $Owner) { break }
    $process = $parent
  }
  "stopping port $Port, pid $($process.ProcessId), $($process.Name)"
  & taskkill.exe /PID $process.ProcessId /T /F | Out-Null
  for ($i = 0; $i -lt 40 -and (Get-Listener $Port); $i++) { Start-Sleep -Milliseconds 500 }
  if (Get-Listener $Port) { throw "port $Port is still in use" }
}

Start-Transcript -Path $Log -Force | Out-Null
try {
  foreach ($port in $Retire) {
    # A leftover that will not go must not keep the workers from being installed.
    try {
      if (-not $RetireOwner) { throw 'RetireOwner is required with Retire' }
      Get-ScheduledTask | Where-Object {
        $_.State -ne 'Disabled' -and (($_.Actions | ForEach-Object { "$($_.Execute) $($_.Arguments)" }) -join ' ') -match $RetireOwner
      } | ForEach-Object { "disabling task $($_.TaskPath)$($_.TaskName)"; $_ | Disable-ScheduledTask | Out-Null }
      Stop-PortOwner $port $RetireOwner
    } catch { "NOT RETIRED port ${port}: $_" }
  }
  foreach ($w in (Get-Content -Raw -Encoding UTF8 $Workers | ConvertFrom-Json)) {
    $existing = Get-ScheduledTask -TaskName $w.Task -ErrorAction SilentlyContinue
    if ($existing) { $existing | Stop-ScheduledTask }
    Stop-PortOwner $w.Port $w.Owner
    $action = New-ScheduledTaskAction -Execute $w.Execute -Argument $w.Arguments -WorkingDirectory $w.Folder
    $settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
    if ($existing) {
      Set-ScheduledTask -TaskName $w.Task -Action $action -Settings $settings | Out-Null
    } else {
      $user = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
      $principal = New-ScheduledTaskPrincipal -UserId $user -LogonType S4U -RunLevel Limited
      Register-ScheduledTask -TaskName $w.Task -Action $action -Settings $settings -Principal $principal -Trigger (New-ScheduledTaskTrigger -AtStartup) | Out-Null
    }
    Start-ScheduledTask $w.Task
    for ($i = 0; $i -lt 60 -and -not (Get-Listener $w.Port); $i++) { Start-Sleep -Milliseconds 500 }
    "$($w.Task): $((Get-ScheduledTask $w.Task).State), listening=$([bool](Get-Listener $w.Port))"
  }
  'DONE'
} catch { "FAILED: $_" } finally { Stop-Transcript | Out-Null }
