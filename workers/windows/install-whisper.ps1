# Run elevated. Installs the Whisper workers as boot tasks that own their python
# process directly. The old tasks ran a .cmd with a 72-hour limit: the scheduler
# then killed only cmd.exe and left python holding the port and the GPU.
param(
  [string]$App = 'D:\Ollama\Whisper\app',
  [string]$Python = 'D:\Ollama\Whisper\runtime\venv\Scripts\python.exe',
  [Parameter(Mandatory)][string]$Log
)
$ErrorActionPreference = 'Stop'
Start-Transcript -Path $Log -Force | Out-Null
try {
  $workers = @(
    @{ Task = 'OpenClawWhisperGpuMedium'; Port = 18082; Env = 'worker-medium.env' },
    @{ Task = 'OpenClawWhisperGpuLarge';  Port = 18083; Env = 'worker-large.env' }
  )
  foreach ($w in $workers) {
    $envFile = Join-Path $App $w.Env
    if (-not (Test-Path $envFile)) { throw "missing $envFile" }
    Stop-ScheduledTask $w.Task
    $listener = Get-NetTCPConnection -State Listen -LocalPort $w.Port -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($listener) {
      $process = Get-CimInstance Win32_Process -Filter "ProcessId=$($listener.OwningProcess)"
      if ($process.Name -ne 'python.exe' -or $process.CommandLine -notmatch 'whisper_gpu_worker\.py') {
        throw "port $($w.Port) belongs to something else: $($process.Name)"
      }
      "stopping $($w.Task) pid $($process.ProcessId)"
      Stop-Process -Id $process.ProcessId -Force
      for ($i = 0; $i -lt 20 -and (Get-NetTCPConnection -State Listen -LocalPort $w.Port -ErrorAction SilentlyContinue); $i++) { Start-Sleep -Milliseconds 500 }
    }
    $action = New-ScheduledTaskAction -Execute $Python -Argument "-B `"$App\whisper_gpu_worker.py`" --env `"$envFile`"" -WorkingDirectory $App
    $settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
    Set-ScheduledTask -TaskName $w.Task -Action $action -Settings $settings | Out-Null
    Start-ScheduledTask $w.Task
    for ($i = 0; $i -lt 30 -and -not (Get-NetTCPConnection -State Listen -LocalPort $w.Port -ErrorAction SilentlyContinue); $i++) { Start-Sleep -Milliseconds 500 }
    "$($w.Task): $((Get-ScheduledTask $w.Task).State), listening=$([bool](Get-NetTCPConnection -State Listen -LocalPort $w.Port -ErrorAction SilentlyContinue))"
  }
  'DONE'
} catch { "FAILED: $_" } finally { Stop-Transcript | Out-Null }
