param(
  [Parameter(Mandatory = $true)]
  [ValidateSet("Start", "Stop")]
  [string]$Action,
  [string]$CodexConfigPath = "$HOME\.codex\config.toml",
  [string]$StateRoot = "$HOME\.codex-retry-gateway",
  [string]$ListenHost = "127.0.0.1",
  [int]$ListenPort = 4610,
  [switch]$NoOpen,
  [switch]$Quiet
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

. (Join-Path $PSScriptRoot "common.ps1")

function Test-CanonicalPathEquals {
  param(
    [Parameter(Mandatory = $true)]
    [string]$Left,
    [Parameter(Mandatory = $true)]
    [string]$Right
  )

  try {
    $leftPath = [System.IO.Path]::GetFullPath($Left)
    $rightPath = [System.IO.Path]::GetFullPath($Right)
    return [System.StringComparer]::OrdinalIgnoreCase.Equals($leftPath, $rightPath)
  } catch {
    return $false
  }
}

function Get-GatewayRuntimeIdentity {
  param(
    [Parameter(Mandatory = $true)]
    $GatewayConfig,
    [Parameter(Mandatory = $true)]
    $ExpectedPaths
  )

  $identity = [pscustomobject]@{
    Observed  = $false
    Verified  = $false
    ProcessId = 0
  }
  $gatewayBaseUrl = Get-GatewayBaseUrlFromConfig -GatewayConfig $GatewayConfig
  if ([string]::IsNullOrWhiteSpace([string]$gatewayBaseUrl)) {
    return $identity
  }
  $healthPath = [string](Get-OptionalPropertyValue `
    -Object $GatewayConfig `
    -Name "health_path" `
    -DefaultValue "/__codex_retry_gateway/health")
  if ([string]::IsNullOrWhiteSpace($healthPath)) {
    $healthPath = "/__codex_retry_gateway/health"
  }

  try {
    $healthResponse = Invoke-WebRequest `
      -Uri ($gatewayBaseUrl.TrimEnd("/") + "/" + $healthPath.TrimStart("/")) `
      -UseBasicParsing `
      -TimeoutSec 2
    $identity.Observed = $true
    if ($healthResponse.StatusCode -lt 200 -or $healthResponse.StatusCode -ge 300) {
      return $identity
    }
    $health = $healthResponse.Content | ConvertFrom-Json
    $processIdProperty = $health.PSObject.Properties["process_id"]
    $gatewayPid = 0
    if (
      -not [bool](Get-OptionalPropertyValue -Object $health -Name "ok" -DefaultValue $false) -or
      $null -eq $processIdProperty -or
      -not [int]::TryParse([string]$processIdProperty.Value, [ref]$gatewayPid) -or
      $gatewayPid -le 0 -or
      -not (Test-ProcessAlive -ProcessId $gatewayPid) -or
      [string](Get-OptionalPropertyValue -Object $health -Name "listen") -cne ("{0}:{1}" -f $GatewayConfig.listen_host, $GatewayConfig.listen_port) -or
      [string](Get-OptionalPropertyValue -Object $health -Name "upstream_base_url") -cne [string]$GatewayConfig.upstream_base_url
    ) {
      return $identity
    }

    $statusResponse = Invoke-WebRequest `
      -Uri ($gatewayBaseUrl.TrimEnd("/") + "/__codex_retry_gateway/api/status") `
      -UseBasicParsing `
      -TimeoutSec 2
    if ($statusResponse.StatusCode -lt 200 -or $statusResponse.StatusCode -ge 300) {
      return $identity
    }
    $status = $statusResponse.Content | ConvertFrom-Json
    $statusProcessId = 0
    $statusProcessIdProperty = $status.PSObject.Properties["process_id"]
    $runtimeConfig = Get-OptionalPropertyValue -Object $status -Name "config"
    $runtimePaths = Get-OptionalPropertyValue -Object $status -Name "paths"
    if (
      -not [bool](Get-OptionalPropertyValue -Object $status -Name "ok" -DefaultValue $false) -or
      $null -eq $statusProcessIdProperty -or
      -not [int]::TryParse([string]$statusProcessIdProperty.Value, [ref]$statusProcessId) -or
      $statusProcessId -ne $gatewayPid -or
      $null -eq $runtimeConfig -or
      $null -eq $runtimePaths -or
      [string](Get-GatewayBaseUrlFromConfig -GatewayConfig $runtimeConfig) -cne $gatewayBaseUrl -or
      [string](Get-OptionalPropertyValue -Object $runtimeConfig -Name "upstream_base_url") -cne [string]$GatewayConfig.upstream_base_url -or
      -not (Test-CanonicalPathEquals -Left ([string](Get-OptionalPropertyValue -Object $runtimePaths -Name "config_path")) -Right $ExpectedPaths.ConfigPath) -or
      -not (Test-CanonicalPathEquals -Left ([string](Get-OptionalPropertyValue -Object $runtimePaths -Name "state_path")) -Right $ExpectedPaths.StatePath) -or
      -not (Test-CanonicalPathEquals -Left ([string](Get-OptionalPropertyValue -Object $runtimePaths -Name "state_root")) -Right $ExpectedPaths.StateRoot) -or
      -not (Test-CanonicalPathEquals -Left ([string](Get-OptionalPropertyValue -Object $runtimePaths -Name "log_path")) -Right $ExpectedPaths.LogPath)
    ) {
      return $identity
    }

    $identity.Verified = $true
    $identity.ProcessId = $gatewayPid
    return $identity
  } catch {
    if ($null -ne $_.Exception.Response) {
      $identity.Observed = $true
    }
    return $identity
  }
}

function Restore-MissingGatewayInstallState {
  param(
    [Parameter(Mandatory = $true)]
    [string]$ConfigPath,
    [Parameter(Mandatory = $true)]
    [string]$GatewayStateRoot
  )

  $paths = Get-GatewayStatePaths -StateRoot $GatewayStateRoot
  if (Test-Path -LiteralPath $paths.StatePath) {
    return $false
  }
  if (-not (Test-Path -LiteralPath $ConfigPath -PathType Leaf)) {
    return $false
  }

  $gatewayConfig = Read-JsonFile -Path $paths.ConfigPath
  if ($null -eq $gatewayConfig) {
    return $false
  }

  $providerContext = Get-CodexProviderContext -CodexConfigPath $ConfigPath
  $gatewayBaseUrl = Get-GatewayBaseUrlFromConfig -GatewayConfig $gatewayConfig
  if (
    [string]::IsNullOrWhiteSpace([string]$gatewayBaseUrl) -or
    -not ([string]$providerContext.CurrentBaseUrl -ceq [string]$gatewayBaseUrl)
  ) {
    return $false
  }

  $upstreamBaseUrl = [string](Get-OptionalPropertyValue -Object $gatewayConfig -Name "upstream_base_url")
  if (
    [string]::IsNullOrWhiteSpace($upstreamBaseUrl) -or
    $upstreamBaseUrl -ceq $gatewayBaseUrl
  ) {
    throw "Missing install state could not be recovered: gateway upstream_base_url is invalid."
  }

  $pidPathExists = Test-Path -LiteralPath $paths.PidPath
  if ($pidPathExists -and -not (Test-Path -LiteralPath $paths.PidPath -PathType Leaf)) {
    throw "Missing install state could not be recovered: gateway PID path is not a file."
  }
  $originalPidContent = if ($pidPathExists) { Get-Content -LiteralPath $paths.PidPath -Raw } else { $null }
  $pidToWrite = $null
  $removeInvalidPid = $false
  $verifiedLivePid = 0
  if (Test-Path -LiteralPath $paths.PidPath -PathType Leaf) {
    $pidRaw = (Get-Content -LiteralPath $paths.PidPath -Raw).Trim()
    $gatewayPid = 0
    if ([string]::IsNullOrWhiteSpace($pidRaw)) {
      $removeInvalidPid = $true
    } elseif (-not [int]::TryParse($pidRaw, [ref]$gatewayPid)) {
      $removeInvalidPid = $true
    } elseif (Test-ProcessAlive -ProcessId $gatewayPid) {
      if (-not (Test-GatewayProcessIdentity -ProcessId $gatewayPid -GatewayConfig $gatewayConfig)) {
        throw "Missing install state could not be recovered: live PID $gatewayPid does not match the configured gateway health identity."
      }
      $verifiedLivePid = $gatewayPid
    }
  }

  $runtimeIdentity = Get-GatewayRuntimeIdentity -GatewayConfig $gatewayConfig -ExpectedPaths $paths
  if ($runtimeIdentity.Observed -and -not $runtimeIdentity.Verified) {
    throw "Missing install state could not be recovered: the configured gateway runtime identity is inconsistent."
  }
  if ($verifiedLivePid -gt 0 -and (-not $runtimeIdentity.Verified -or $runtimeIdentity.ProcessId -ne $verifiedLivePid)) {
    throw "Missing install state could not be recovered: live PID $verifiedLivePid could not be bound to the configured gateway runtime."
  }
  if ($runtimeIdentity.Verified) {
    $pidToWrite = $runtimeIdentity.ProcessId
  }

  $backupCandidates = if (Test-Path -LiteralPath $paths.BackupDir -PathType Container) {
    @(Get-ChildItem -LiteralPath $paths.BackupDir -File | Sort-Object -Property `
      @{ Expression = { $_.LastWriteTimeUtc }; Descending = $true }, `
      @{ Expression = { $_.Name }; Descending = $true })
  } else {
    @()
  }

  $matchingBackup = $null
  foreach ($backup in $backupCandidates) {
    try {
      $backupProviderContext = Get-CodexProviderContext -CodexConfigPath $backup.FullName
      if (
        [string]$backupProviderContext.ProviderName -ceq [string]$providerContext.ProviderName -and
        [string]$backupProviderContext.CurrentBaseUrl -ceq $upstreamBaseUrl
      ) {
        $matchingBackup = $backup
        break
      }
    } catch {
      continue
    }
  }

  if ($null -eq $matchingBackup) {
    throw "Missing install state could not be recovered: no backup matches provider '$($providerContext.ProviderName)' and the configured gateway upstream."
  }

  $recoveredAt = (Get-Date).ToString("o")
  $recoveredState = [ordered]@{
    installed_at        = $recoveredAt
    last_started_at     = $recoveredAt
    codex_config_path   = [System.IO.Path]::GetFullPath($ConfigPath)
    provider_name       = $providerContext.ProviderName
    original_base_url   = $upstreamBaseUrl
    gateway_base_url    = $gatewayBaseUrl
    gateway_config_path = [System.IO.Path]::GetFullPath($paths.ConfigPath)
    gateway_log_path    = [System.IO.Path]::GetFullPath($paths.LogPath)
    gateway_pid_path    = [System.IO.Path]::GetFullPath($paths.PidPath)
    latest_backup_path  = $matchingBackup.FullName
    state_root          = [System.IO.Path]::GetFullPath($paths.StateRoot)
  }
  $stateWasWritten = $false
  try {
    Write-JsonFile -Path $paths.StatePath -Value $recoveredState
    $stateWasWritten = $true
    if ($null -ne $pidToWrite) {
      Write-Utf8NoBomFile -Path $paths.PidPath -Content ("{0}`n" -f $pidToWrite)
    } elseif ($removeInvalidPid) {
      Remove-Item -LiteralPath $paths.PidPath -Force -ErrorAction SilentlyContinue
    }
  } catch {
    if ($stateWasWritten) {
      Remove-Item -LiteralPath $paths.StatePath -Force -ErrorAction SilentlyContinue
    }
    if ($pidPathExists) {
      Write-Utf8NoBomFile -Path $paths.PidPath -Content $originalPidContent
    } else {
      Remove-Item -LiteralPath $paths.PidPath -Force -ErrorAction SilentlyContinue
    }
    throw
  }

  Write-Output "Recovered missing gateway install state"
  Write-Output "provider=$($providerContext.ProviderName)"
  Write-Output "backup=$($matchingBackup.FullName)"
  return $true
}

$null = Restore-MissingGatewayInstallState `
  -ConfigPath $CodexConfigPath `
  -GatewayStateRoot $StateRoot

if ($Action -eq "Start") {
  & (Join-Path $PSScriptRoot "launch-ui.ps1") `
    -CodexConfigPath $CodexConfigPath `
    -StateRoot $StateRoot `
    -ListenHost $ListenHost `
    -ListenPort $ListenPort `
    -NoOpen:$NoOpen
  return
}

& (Join-Path $PSScriptRoot "restore-codex-config.ps1") `
  -StateRoot $StateRoot `
  -CodexConfigPath $CodexConfigPath `
  -Quiet:$Quiet
