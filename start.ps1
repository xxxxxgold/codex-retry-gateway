param(
  [string]$CodexConfigPath = "$HOME\.codex\config.toml",
  [string]$StateRoot = "$HOME\.codex-retry-gateway",
  [string]$ListenHost = "127.0.0.1",
  [int]$ListenPort = 4610,
  [switch]$NoOpen
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

& (Join-Path $PSScriptRoot "scripts\launch-ui.ps1") `
  -CodexConfigPath $CodexConfigPath `
  -StateRoot $StateRoot `
  -ListenHost $ListenHost `
  -ListenPort $ListenPort `
  -NoOpen:$NoOpen
