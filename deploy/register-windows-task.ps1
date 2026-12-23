<#
.SYNOPSIS
    Register, inspect, or remove the windowless Windows Task Scheduler jobs for Feishu AI Avatar.

.DESCRIPTION
    Registers per-user Windows Task Scheduler jobs that start at user logon without Administrator
    privileges and run via `pythonw.exe` (no console window) with UTF-8 mode enabled and automatic
    restart policy:
      1. `FeishuAIAvatarDaemon`       -> `scripts\feishu_inbox_daemon.py` (multi-lane inbox daemon)
      2. `FeishuAIAvatarCardCallback` -> `scripts\card_action_handler.py --consume --reconnect`
         (interactive decision-card callback listener; pass `-SkipCardCallback` to omit)

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Install
    powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Status
    powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Uninstall
#>
[CmdletBinding()]
param(
    [switch]$Install,
    [switch]$Uninstall,
    [switch]$Status,
    [switch]$WithCardCallback,
    [string]$TaskName = "FeishuAIAvatarDaemon",
    [Alias("CardCallbackTaskName")]
    [string]$CardTaskName = "FeishuAIAvatarCardCallback",
    [switch]$SkipCardCallback,
    [string]$PythonPath = "",
    [string]$StateDir = "",
    [switch]$NoStart,
    [switch]$UseSchtasks
)

$ErrorActionPreference = "Stop"

if ($WithCardCallback -and $SkipCardCallback) {
    throw "Cannot specify both -WithCardCallback and -SkipCardCallback."
}
$ManageCardCallback = -not $SkipCardCallback

$RepoDir = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$DaemonScript = Join-Path $RepoDir "scripts\feishu_inbox_daemon.py"
$CardCallbackScript = Join-Path $RepoDir "scripts\card_action_handler.py"

if ([string]::IsNullOrWhiteSpace($StateDir)) {
    if (-not [string]::IsNullOrWhiteSpace($env:FEISHU_AVATAR_STATE_DIR)) {
        $StateDir = $env:FEISHU_AVATAR_STATE_DIR
    } else {
        $StateDir = Join-Path $env:USERPROFILE ".config\feishu-ai-avatar"
    }
}
$ConfigFile = Join-Path $StateDir "config.json"
$LogFile = Join-Path $StateDir "daemon.log"
$CardLogFile = Join-Path $StateDir "card-action.log"

function Test-IsAdministrator {
    try {
        $identity = [System.Security.Principal.WindowsIdentity]::GetCurrent()
        $principal = New-Object System.Security.Principal.WindowsPrincipal($identity)
        return $principal.IsInRole([System.Security.Principal.WindowsBuiltInRole]::Administrator)
    } catch {
        return $false
    }
}

if (Test-IsAdministrator) {
    Write-Host "[WARN] Detected elevated Administrator PowerShell! Please run this script from a standard (non-admin) PowerShell window."
    Write-Host "[WARN] Starting the daemon or LarkAgentX from an Administrator terminal can create elevated orphan processes that standard-user CIM queries cannot inspect or stop."
}

function Invoke-Schtasks {
    param(
        [string[]]$Arguments,
        [switch]$Silent
    )
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        if ($Silent) {
            & $SchtasksBin @Arguments 2>&1 | Out-Null
        } else {
            & $SchtasksBin @Arguments | ForEach-Object { [Console]::Out.WriteLine([string]$_) }
        }
        return [int]$LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevPref
    }
}

function Resolve-PythonWindowless {
    param([string]$ExplicitPath)

    $basePy = $ExplicitPath
    if ([string]::IsNullOrWhiteSpace($basePy)) {
        $pyCmd = Get-Command python -ErrorAction SilentlyContinue
        if ($pyCmd) {
            $basePy = $pyCmd.Source
        } else {
            $pyLauncher = Get-Command py -ErrorAction SilentlyContinue
            if ($pyLauncher) {
                $prevPref = $ErrorActionPreference
                $ErrorActionPreference = "Continue"
                try {
                    $detected = & py -3 -c "import sys; print(sys.executable)" 2>$null
                    if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace($detected)) {
                        $basePy = $detected.Trim()
                    }
                } finally {
                    $ErrorActionPreference = $prevPref
                }
            }
        }
    }

    if ([string]::IsNullOrWhiteSpace($basePy) -or -not (Test-Path $basePy)) {
        throw "Python 3.10+ executable not found. Pass -PythonPath <path-to-python.exe> or add Python to PATH."
    }

    $pyDir = Split-Path -Parent $basePy
    $pythonw = Join-Path $pyDir "pythonw.exe"
    if (Test-Path $pythonw) {
        return $pythonw
    }
    Write-Warning "pythonw.exe not found next to $basePy; falling back to $basePy."
    return $basePy
}

function New-AvatarTaskXml {
    param(
        [string]$Description,
        [string]$UserName,
        [string]$Command,
        [string]$Arguments,
        [string]$WorkDir
    )
    $xmlDesc = [System.Security.SecurityElement]::Escape($Description)
    $xmlUser = [System.Security.SecurityElement]::Escape($UserName)
    $xmlCmd = [System.Security.SecurityElement]::Escape($Command)
    $xmlArgs = [System.Security.SecurityElement]::Escape($Arguments)
    $xmlWorkDir = [System.Security.SecurityElement]::Escape($WorkDir)
    return @"
<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>$xmlDesc</Description>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
      <UserId>$xmlUser</UserId>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <UserId>$xmlUser</UserId>
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <StartWhenAvailable>true</StartWhenAvailable>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>999</Count>
    </RestartOnFailure>
    <Enabled>true</Enabled>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>$xmlCmd</Command>
      <Arguments>$xmlArgs</Arguments>
      <WorkingDirectory>$xmlWorkDir</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"@
}

function Install-SingleAvatarTask {
    param(
        [string]$Name,
        [string]$Description,
        [string]$PythonExe,
        [string]$Arguments,
        [string]$WorkDir,
        [string]$UserName,
        [string]$TaskLogFile,
        [bool]$UseCmdlet,
        [bool]$SkipStart
    )

    Write-Host "Registering windowless scheduled task '$Name'..."
    Write-Host "  Executable : $PythonExe"
    Write-Host "  Arguments  : $Arguments"
    Write-Host "  WorkDir    : $WorkDir"
    Write-Host "  StateDir   : $StateDir"
    Write-Host "  User       : $UserName (Limited / no Admin required)"
    Write-Host "  LogFile    : $TaskLogFile"

    if ($UseCmdlet) {
        $action = New-ScheduledTaskAction `
            -Execute $PythonExe `
            -Argument $Arguments `
            -WorkingDirectory $WorkDir
        $trigger = New-ScheduledTaskTrigger -AtLogOn -User $UserName
        $principal = New-ScheduledTaskPrincipal `
            -UserId $UserName `
            -LogonType Interactive `
            -RunLevel Limited
        $settings = New-ScheduledTaskSettingsSet `
            -AllowStartIfOnBatteries `
            -DontStopIfGoingOnBatteries `
            -StartWhenAvailable `
            -MultipleInstances IgnoreNew `
            -ExecutionTimeLimit (New-TimeSpan -Days 0) `
            -RestartCount 999 `
            -RestartInterval (New-TimeSpan -Minutes 1)

        Register-ScheduledTask `
            -TaskName $Name `
            -Action $action `
            -Trigger $trigger `
            -Principal $principal `
            -Settings $settings `
            -Description $Description `
            -Force | Out-Null

        Write-Host "[OK]   Registered scheduled task '$Name'."
        if (-not $SkipStart) {
            Start-ScheduledTask -TaskName $Name
            Write-Host "[OK]   Started task '$Name'."
        }
        return 0
    }

    # Use an XML task definition for schtasks.exe to avoid /TR quote-escaping issues on paths with spaces
    $taskXml = New-AvatarTaskXml `
        -Description $Description `
        -UserName $UserName `
        -Command $PythonExe `
        -Arguments $Arguments `
        -WorkDir $WorkDir
    $tmpXml = Join-Path ([System.IO.Path]::GetTempPath()) ("feishu-avatar-task-{0}.xml" -f [System.Guid]::NewGuid().ToString("N"))
    $createExitCode = 0
    try {
        [System.IO.File]::WriteAllText($tmpXml, $taskXml, [System.Text.Encoding]::Unicode)
        $createExitCode = Invoke-Schtasks -Arguments @("/Create", "/TN", $Name, "/XML", $tmpXml, "/F")
    } finally {
        if (Test-Path $tmpXml) {
            Remove-Item -Path $tmpXml -Force -ErrorAction SilentlyContinue
        }
    }
    if ($createExitCode -ne 0) {
        [Console]::Error.WriteLine("[ERROR] schtasks /Create failed for task '$Name' with exit code $createExitCode.")
        exit $createExitCode
    }
    Write-Host "[OK]   Registered scheduled task '$Name' via schtasks."
    if (-not $SkipStart) {
        $runExitCode = Invoke-Schtasks -Arguments @("/Run", "/TN", $Name)
        if ($runExitCode -ne 0) {
            [Console]::Error.WriteLine("[ERROR] schtasks /Run failed for task '$Name' with exit code $runExitCode.")
            exit $runExitCode
        }
        Write-Host "[OK]   Started task '$Name'."
    }
    return 0
}

function Show-SingleAvatarTaskStatus {
    param(
        [string]$Name,
        [string]$TaskLogFile,
        [bool]$UseCmdlet
    )
    Write-Host "=== Feishu AI Avatar Windows Task Status ($Name) ==="
    if ($UseCmdlet) {
        $task = Get-ScheduledTask -TaskName $Name -ErrorAction SilentlyContinue
        if (-not $task) {
            Write-Host "[INFO] Task '$Name' is not registered."
            return 1
        }
        $info = Get-ScheduledTaskInfo -TaskName $Name
        Write-Host ("TaskName       : {0}" -f $task.TaskName)
        Write-Host ("State          : {0}" -f $task.State)
        Write-Host ("LastRunTime    : {0}" -f $info.LastRunTime)
        Write-Host ("LastTaskResult : {0}" -f $info.LastTaskResult)
        Write-Host ("LogFile        : {0}" -f $TaskLogFile)
        if ($task.Actions.Count -gt 0) {
            Write-Host ("Execute        : {0} {1}" -f $task.Actions[0].Execute, $task.Actions[0].Arguments)
        }
        return 0
    } else {
        return (Invoke-Schtasks -Arguments @("/Query", "/TN", $Name, "/V", "/FO", "LIST"))
    }
}

function Uninstall-SingleAvatarTask {
    param(
        [string]$Name,
        [bool]$UseCmdlet,
        [bool]$IgnoreMissing = $false
    )
    Write-Host "Removing scheduled task '$Name'..."
    if ($UseCmdlet) {
        $existing = Get-ScheduledTask -TaskName $Name -ErrorAction SilentlyContinue
        if (-not $existing) {
            Write-Host "[INFO] Task '$Name' does not exist."
            return 0
        }
        try {
            Stop-ScheduledTask -TaskName $Name -ErrorAction SilentlyContinue
        } catch {
            # Ignore if task is not currently running
        }
        Unregister-ScheduledTask -TaskName $Name -Confirm:$false
        Write-Host "[OK]   Unregistered task '$Name'."
        return 0
    } else {
        $null = Invoke-Schtasks -Arguments @("/End", "/TN", $Name) -Silent
        $deleteExitCode = Invoke-Schtasks -Arguments @("/Delete", "/TN", $Name, "/F")
        if ($deleteExitCode -eq 0) {
            Write-Host "[OK]   Deleted task '$Name' via schtasks."
            return 0
        }
        if ($IgnoreMissing) {
            Write-Host "[INFO] Task '$Name' was not registered or already removed (exit code $deleteExitCode)."
            return 0
        }
        [Console]::Error.WriteLine("[ERROR] Failed to delete task '$Name' via schtasks (exit code $deleteExitCode).")
        return $deleteExitCode
    }
}

function Show-Usage {
    Write-Host "Usage:"
    Write-Host "  powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Install"
    Write-Host "  powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Status"
    Write-Host "  powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Uninstall"
    Write-Host "Options:"
    Write-Host "  -WithCardCallback   Explicitly include the card callback listener (enabled by default)"
    Write-Host "  -SkipCardCallback   Manage only the inbox daemon task without the card callback listener"
}

if (-not ($Install -or $Uninstall -or $Status)) {
    Show-Usage
    exit 0
}

$hasScheduledTasksCmdlet = (-not $UseSchtasks) -and [bool](Get-Command Register-ScheduledTask -ErrorAction SilentlyContinue)
$SchtasksBin = if (-not [string]::IsNullOrWhiteSpace($env:FEISHU_AVATAR_SCHTASKS_BIN)) {
    $env:FEISHU_AVATAR_SCHTASKS_BIN
} else {
    "schtasks.exe"
}

if ($Status) {
    $daemonRc = Show-SingleAvatarTaskStatus -Name $TaskName -TaskLogFile $LogFile -UseCmdlet $hasScheduledTasksCmdlet
    $cardRc = 0
    if ($ManageCardCallback) {
        Write-Host ""
        $cardRc = Show-SingleAvatarTaskStatus -Name $CardTaskName -TaskLogFile $CardLogFile -UseCmdlet $hasScheduledTasksCmdlet
    }
    if ($daemonRc -ne 0) {
        exit $daemonRc
    }
    exit $cardRc
}

if ($Uninstall) {
    $daemonRc = Uninstall-SingleAvatarTask -Name $TaskName -UseCmdlet $hasScheduledTasksCmdlet -IgnoreMissing $false
    if ($ManageCardCallback) {
        $null = Uninstall-SingleAvatarTask -Name $CardTaskName -UseCmdlet $hasScheduledTasksCmdlet -IgnoreMissing $true
    }
    exit $daemonRc
}

if ($Install) {
    if (-not (Test-Path $DaemonScript)) {
        throw "Daemon script not found at $DaemonScript"
    }
    if ($ManageCardCallback -and -not (Test-Path $CardCallbackScript)) {
        throw "Card callback script not found at $CardCallbackScript"
    }
    if (-not (Test-Path $StateDir)) {
        New-Item -ItemType Directory -Path $StateDir -Force | Out-Null
    }

    $pythonExe = Resolve-PythonWindowless -ExplicitPath $PythonPath
    $currentUser = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name

    $daemonArgs = "-X utf8 -u `"$DaemonScript`" --state-dir `"$StateDir`" --log-file `"$LogFile`""
    $null = Install-SingleAvatarTask `
        -Name $TaskName `
        -Description "Feishu AI Avatar multi-lane inbox daemon (windowless pythonw.exe)" `
        -PythonExe $pythonExe `
        -Arguments $daemonArgs `
        -WorkDir $RepoDir `
        -UserName $currentUser `
        -TaskLogFile $LogFile `
        -UseCmdlet $hasScheduledTasksCmdlet `
        -SkipStart ([bool]$NoStart)

    if ($ManageCardCallback) {
        Write-Host ""
        $cardArgs = "-X utf8 -u `"$CardCallbackScript`" --consume --reconnect --state-dir `"$StateDir`" --config `"$ConfigFile`" --log-file `"$CardLogFile`""
        $null = Install-SingleAvatarTask `
            -Name $CardTaskName `
            -Description "Feishu AI Avatar interactive card callback listener (windowless pythonw.exe)" `
            -PythonExe $pythonExe `
            -Arguments $cardArgs `
            -WorkDir $RepoDir `
            -UserName $currentUser `
            -TaskLogFile $CardLogFile `
            -UseCmdlet $hasScheduledTasksCmdlet `
            -SkipStart ([bool]$NoStart)
    }

    Write-Host ""
    Write-Host "Useful commands:"
    Write-Host "  Check status : powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Status"
    Write-Host "  Tail logs    : Get-Content -Path `"$LogFile`" -Encoding UTF8 -Wait"
    if ($ManageCardCallback) {
        Write-Host "  Card CB log  : Get-Content -Path `"$CardLogFile`" -Encoding UTF8 -Wait"
    }
    Write-Host "  Uninstall    : powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Uninstall"
}
