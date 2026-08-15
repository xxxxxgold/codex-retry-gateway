param(
  [string]$StateRoot = "$HOME\.codex-retry-gateway",
  [switch]$Quiet
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

. (Join-Path $PSScriptRoot "common.ps1")

$paths = Get-GatewayStatePaths -StateRoot $StateRoot
if (-not (Test-Path -LiteralPath $paths.PidPath)) {
  if (-not $Quiet) {
    Write-Output "No running gateway PID file was found."
  }
  return
}

$pidRaw = (Get-Content -LiteralPath $paths.PidPath -Raw).Trim()
if (-not $pidRaw) {
  Remove-Item -LiteralPath $paths.PidPath -Force
  if (-not $Quiet) {
    Write-Output "Gateway PID file was empty and has been removed."
  }
  return
}

$gatewayPid = 0
if (-not [int]::TryParse($pidRaw, [ref]$gatewayPid) -or $gatewayPid -le 0) {
  Remove-Item -LiteralPath $paths.PidPath -Force
  if (-not $Quiet) {
    Write-Output "Gateway PID file was invalid and has been removed."
  }
  return
}

if (Test-ProcessAlive -ProcessId $gatewayPid) {
  $gatewayConfig = Read-JsonFile -Path $paths.ConfigPath
  if ($null -eq $gatewayConfig) {
    $state = Read-JsonFile -Path $paths.StatePath
    $gatewayBaseUrlProperty = if ($state) { $state.PSObject.Properties["gateway_base_url"] } else { $null }
    if (
      $null -ne $gatewayBaseUrlProperty -and
      -not [string]::IsNullOrWhiteSpace([string]$gatewayBaseUrlProperty.Value)
    ) {
      $gatewayConfig = Get-GatewayRuntimeConfig `
        -GatewayBaseUrl ([string]$gatewayBaseUrlProperty.Value) `
        -ProcessId $gatewayPid
    }
  }
  if ($null -eq $gatewayConfig -or -not (Test-GatewayProcessIdentity -ProcessId $gatewayPid -GatewayConfig $gatewayConfig)) {
    throw "Gateway PID could not be verified and was not stopped: $gatewayPid"
  }
  Wait-GatewayInterceptErrorWrites -GatewayConfig $gatewayConfig
  Stop-Process -Id $gatewayPid -Force
}

Remove-Item -LiteralPath $paths.PidPath -Force -ErrorAction SilentlyContinue
if (-not $Quiet) {
  Write-Output "Gateway stopped. PID=$gatewayPid"
}
