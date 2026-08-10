param(
  [string]$StateRoot = "$HOME\.codex-retry-gateway",
  [string]$CodexConfigPath = "$HOME\.codex\config.toml"
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

& (Join-Path $PSScriptRoot "scripts\restore-codex-config.ps1") `
  -StateRoot $StateRoot `
  -CodexConfigPath $CodexConfigPath
