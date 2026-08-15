param(
  [string]$CodexConfigPath = "$HOME\.codex\config.toml",
  [string]$StateRoot = "$HOME\.codex-retry-gateway",
  [string]$ListenHost = "127.0.0.1",
  [int]$ListenPort = 4610,
  [switch]$NoOpen
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

. (Join-Path $PSScriptRoot "common.ps1")

function Test-SameGatewayPath {
  param(
    [string]$Left,
    [string]$Right
  )

  if ([string]::IsNullOrWhiteSpace($Left) -or [string]::IsNullOrWhiteSpace($Right)) {
    return $false
  }
  try {
    return [System.StringComparer]::OrdinalIgnoreCase.Equals(
      [System.IO.Path]::GetFullPath($Left),
      [System.IO.Path]::GetFullPath($Right)
    )
  } catch {
    return $false
  }
}

function Test-GatewayJsonInteger {
  param($Value)

  return (
    $Value -is [byte] -or
    $Value -is [int16] -or
    $Value -is [int32] -or
    $Value -is [int64] -or
    (
      $Value -is [double] -and
      -not [double]::IsNaN([double]$Value) -and
      -not [double]::IsInfinity([double]$Value) -and
      [math]::Truncate([double]$Value) -eq [double]$Value
    )
  )
}

function Get-RehydratedGatewayRawConfig {
  param(
    [Parameter(Mandatory = $true)]
    [string]$GatewayBaseUrl,
    [Parameter(Mandatory = $true)]
    [int]$ProcessId,
    [Parameter(Mandatory = $true)]
    $Paths
  )

  if (-not (Test-ProcessAlive -ProcessId $ProcessId)) {
    throw "Gateway raw config recovery requires a live verified PID."
  }
  $normalizedGatewayBaseUrl = $GatewayBaseUrl.TrimEnd("/")
  if ([string]::IsNullOrWhiteSpace($normalizedGatewayBaseUrl)) {
    throw "Gateway raw config recovery requires a valid gateway base URL."
  }

  $statusResponse = Invoke-WebRequest `
    -Uri ($normalizedGatewayBaseUrl + "/__codex_retry_gateway/api/status") `
    -UseBasicParsing `
    -TimeoutSec 2
  if ($statusResponse.StatusCode -lt 200 -or $statusResponse.StatusCode -ge 300) {
    throw "Gateway status rejected raw config recovery with HTTP $($statusResponse.StatusCode)."
  }
  $status = $statusResponse.Content | ConvertFrom-Json
  $statusProcessId = Get-OptionalPropertyValue -Object $status -Name "process_id"
  $publicConfig = Get-OptionalPropertyValue -Object $status -Name "config"
  $statusPaths = Get-OptionalPropertyValue -Object $status -Name "paths"
  $publicProviderPool = Get-OptionalPropertyValue -Object $publicConfig -Name "provider_pool"
  $revisionValue = Get-OptionalPropertyValue -Object $publicConfig -Name "config_revision"
  $publicGatewayBaseUrl = Get-GatewayBaseUrlFromConfig -GatewayConfig $publicConfig
  $expectedListen = if ($publicConfig) {
    "{0}:{1}" -f ([string]$publicConfig.listen_host), ([string]$publicConfig.listen_port)
  } else {
    ""
  }
  if (
    $null -eq $publicConfig -or
    $null -eq $publicProviderPool -or
    -not (Test-GatewayJsonInteger -Value $revisionValue) -or
    [long]$revisionValue -lt 1 -or
    [int]$statusProcessId -ne $ProcessId -or
    ([string](Get-OptionalPropertyValue -Object $status -Name "listen")) -cne $expectedListen -or
    $publicGatewayBaseUrl.TrimEnd("/") -cne $normalizedGatewayBaseUrl -or
    $null -eq $statusPaths -or
    -not (Test-SameGatewayPath -Left ([string](Get-OptionalPropertyValue -Object $statusPaths -Name "config_path")) -Right $Paths.ConfigPath) -or
    -not (Test-SameGatewayPath -Left ([string](Get-OptionalPropertyValue -Object $statusPaths -Name "state_path")) -Right $Paths.StatePath) -or
    -not (Test-SameGatewayPath -Left ([string](Get-OptionalPropertyValue -Object $statusPaths -Name "state_root")) -Right $Paths.StateRoot) -or
    -not (Test-SameGatewayPath -Left ([string](Get-OptionalPropertyValue -Object $statusPaths -Name "log_path")) -Right $Paths.LogPath)
  ) {
    throw "Gateway status identity did not match the requested raw config recovery target."
  }

  $healthPath = [string](Get-OptionalPropertyValue `
    -Object $publicConfig `
    -Name "health_path" `
    -DefaultValue "/__codex_retry_gateway/health")
  $healthResponse = Invoke-WebRequest `
    -Uri ($normalizedGatewayBaseUrl + $healthPath) `
    -UseBasicParsing `
    -TimeoutSec 2
  if ($healthResponse.StatusCode -lt 200 -or $healthResponse.StatusCode -ge 300) {
    throw "Gateway health rejected raw config recovery with HTTP $($healthResponse.StatusCode)."
  }
  $health = $healthResponse.Content | ConvertFrom-Json
  if (
    [int](Get-OptionalPropertyValue -Object $health -Name "process_id") -ne $ProcessId -or
    ([string](Get-OptionalPropertyValue -Object $health -Name "listen")) -cne $expectedListen -or
    ([string](Get-OptionalPropertyValue -Object $health -Name "upstream_base_url")) -cne ([string]$publicConfig.upstream_base_url)
  ) {
    throw "Gateway health identity did not match the verified status snapshot."
  }

  $credentialOperations = @()
  $providersProperty = $publicProviderPool.PSObject.Properties["providers"]
  $publicProviders = if ($null -eq $providersProperty) { @() } else { @($providersProperty.Value) }
  foreach ($provider in $publicProviders) {
    $accountsProperty = $provider.PSObject.Properties["accounts"]
    $publicAccounts = if ($null -eq $accountsProperty) { @() } else { @($accountsProperty.Value) }
    foreach ($account in $publicAccounts) {
      $credentialOperations += [ordered]@{
        provider_id = [string]$provider.id
        account_id  = [string]$account.id
        op          = "keep"
      }
    }
  }

  $expectedRevision = [long]$revisionValue
  $saveBody = [ordered]@{
    expected_revision = $expectedRevision
    provider_pool     = $publicProviderPool
    credential_ops    = $credentialOperations
  } | ConvertTo-Json -Depth 100 -Compress
  $saveResponse = Invoke-WebRequest `
    -Uri ($normalizedGatewayBaseUrl + "/__codex_retry_gateway/api/config") `
    -Method Post `
    -ContentType "application/json; charset=utf-8" `
    -Body ([System.Text.Encoding]::UTF8.GetBytes($saveBody)) `
    -UseBasicParsing `
    -TimeoutSec 2
  if ($saveResponse.StatusCode -lt 200 -or $saveResponse.StatusCode -ge 300) {
    throw "Gateway rejected raw config recovery with HTTP $($saveResponse.StatusCode)."
  }
  $savePayload = $saveResponse.Content | ConvertFrom-Json
  $savedPublicConfig = Get-OptionalPropertyValue -Object $savePayload -Name "config"
  if (
    $null -eq $savedPublicConfig -or
    [long](Get-OptionalPropertyValue -Object $savedPublicConfig -Name "config_revision") -ne $expectedRevision + 1
  ) {
    throw "Gateway raw config recovery response returned an unexpected revision."
  }

  try {
    $rawContent = [System.IO.File]::ReadAllText($Paths.ConfigPath, [System.Text.Encoding]::UTF8)
    $rawConfig = $rawContent | ConvertFrom-Json
  } catch {
    throw "Gateway raw config could not be re-read from disk after live recovery."
  }
  if (
    $null -eq $rawConfig -or
    [long](Get-OptionalPropertyValue -Object $rawConfig -Name "config_revision") -ne $expectedRevision + 1 -or
    $rawContent -match '"credential_(?:configured|preview)"\s*:'
  ) {
    throw "Gateway raw config did not satisfy the live recovery contract."
  }

  $rawProviderPool = Get-OptionalPropertyValue -Object $rawConfig -Name "provider_pool"
  $rawProvidersProperty = if ($rawProviderPool) { $rawProviderPool.PSObject.Properties["providers"] } else { $null }
  $rawProviders = if ($null -eq $rawProvidersProperty) { @() } else { @($rawProvidersProperty.Value) }
  foreach ($publicProvider in $publicProviders) {
    $rawProvider = @($rawProviders | Where-Object { [string]$_.id -ceq [string]$publicProvider.id })
    if ($rawProvider.Count -ne 1) {
      throw "Gateway raw provider pool identity changed during recovery."
    }
    $publicAccountsProperty = $publicProvider.PSObject.Properties["accounts"]
    $providerAccounts = if ($null -eq $publicAccountsProperty) { @() } else { @($publicAccountsProperty.Value) }
    $rawAccountsProperty = $rawProvider[0].PSObject.Properties["accounts"]
    $rawAccounts = if ($null -eq $rawAccountsProperty) { @() } else { @($rawAccountsProperty.Value) }
    foreach ($publicAccount in $providerAccounts) {
      $rawAccount = @($rawAccounts | Where-Object { [string]$_.id -ceq [string]$publicAccount.id })
      if ($rawAccount.Count -ne 1) {
        throw "Gateway raw account identity changed during recovery."
      }
      $credentialConfigured = [bool](Get-OptionalPropertyValue `
        -Object $publicAccount `
        -Name "credential_configured" `
        -DefaultValue $false)
      $rawCredential = Get-OptionalPropertyValue -Object $rawAccount[0] -Name "credential"
      $rawApiKey = [string](Get-OptionalPropertyValue -Object $rawCredential -Name "api_key")
      if ($credentialConfigured -ne (-not [string]::IsNullOrWhiteSpace($rawApiKey))) {
        throw "Gateway raw credential state did not match the public snapshot after recovery."
      }
    }
  }
  return $rawConfig
}

$paths = Get-GatewayStatePaths -StateRoot $StateRoot
Ensure-Directory -Path $paths.StateRoot
Ensure-Directory -Path $paths.ConfigDir
Ensure-Directory -Path $paths.LogDir
Ensure-Directory -Path $paths.BackupDir

if (-not (Test-Path -LiteralPath $CodexConfigPath)) {
  throw "Codex config file was not found: $CodexConfigPath"
}

$providerContext = Get-CodexProviderContext -CodexConfigPath $CodexConfigPath
$currentBaseUrl = [string]$providerContext.CurrentBaseUrl
$requestedGatewayBaseUrl = Get-GatewayBaseUrl -ListenHost $ListenHost -ListenPort $ListenPort
$existingState = Read-JsonFile -Path $paths.StatePath
$existingGatewayConfig = Read-JsonFile -Path $paths.ConfigPath
$installIdentityMatches = Test-GatewayInstallIdentity `
  -State $existingState `
  -ProviderName $providerContext.ProviderName `
  -CodexConfigPath $CodexConfigPath
if ($null -eq $existingGatewayConfig -and $installIdentityMatches -and (Test-Path -LiteralPath $paths.PidPath)) {
  $runtimePidRaw = (Get-Content -LiteralPath $paths.PidPath -Raw).Trim()
  $runtimePid = 0
  $gatewayBaseUrlProperty = $existingState.PSObject.Properties["gateway_base_url"]
  if (
    [int]::TryParse($runtimePidRaw, [ref]$runtimePid) -and
    (Test-ProcessAlive -ProcessId $runtimePid) -and
    $null -ne $gatewayBaseUrlProperty -and
    -not [string]::IsNullOrWhiteSpace([string]$gatewayBaseUrlProperty.Value)
  ) {
    $existingGatewayConfig = Get-RehydratedGatewayRawConfig `
      -GatewayBaseUrl ([string]$gatewayBaseUrlProperty.Value) `
      -ProcessId $runtimePid `
      -Paths $paths
  }
}
$originalBaseUrl = if ($existingState -and -not [string]::IsNullOrWhiteSpace([string]$existingState.original_base_url)) {
  [string]$existingState.original_base_url
} elseif ($existingGatewayConfig -and -not [string]::IsNullOrWhiteSpace([string]$existingGatewayConfig.upstream_base_url)) {
  [string]$existingGatewayConfig.upstream_base_url
} else {
  $null
}

$canReuseExistingInstall =
  ($null -ne $existingGatewayConfig) -and
  (-not [string]::IsNullOrWhiteSpace([string]$originalBaseUrl)) -and
  $installIdentityMatches

$mode = "install"

if (-not $canReuseExistingInstall) {
  & (Join-Path $PSScriptRoot "install-for-current-provider.ps1") `
    -CodexConfigPath $CodexConfigPath `
    -StateRoot $StateRoot `
    -ListenHost $ListenHost `
    -ListenPort $ListenPort `
    -InternalFromLaunchUi
} else {
  $mode = "reuse"
  $previousCodexConfigContent = Get-Content -LiteralPath $CodexConfigPath -Raw
  $previousGatewayConfigContent = if (Test-Path -LiteralPath $paths.ConfigPath) { Get-Content -LiteralPath $paths.ConfigPath -Raw } else { $null }
  $previousGatewayRuntimeConfigContent = ($existingGatewayConfig | ConvertTo-Json -Depth 100) + "`n"
  $previousStateContent = if (Test-Path -LiteralPath $paths.StatePath) { Get-Content -LiteralPath $paths.StatePath -Raw } else { $null }
  $providerConfigWritten = $false
  $gatewayConfigWritten = $false
  $stateWritten = $false
  $gatewayLifecycleAttempted = $false
  $previousGatewayHealthy = $false
  $latestBackupProperty = if ($existingState) { $existingState.PSObject.Properties["latest_backup_path"] } else { $null }
  $recoveryBackupPath = if (
    $null -ne $latestBackupProperty -and
    -not [string]::IsNullOrWhiteSpace([string]$latestBackupProperty.Value)
  ) {
    [string]$latestBackupProperty.Value
  } else {
    ""
  }
  $recoveryBackupCreated = $false

  try {
    $reusableGatewayConfig = $existingGatewayConfig | ConvertTo-Json -Depth 100 | ConvertFrom-Json
    $hasCapacityRetry = $null -ne $reusableGatewayConfig.PSObject.Properties["capacity_retry"]
    $hasLegacyCapacityPolicy =
      $null -ne $reusableGatewayConfig.PSObject.Properties["capacity_error_action"] -or
      $null -ne $reusableGatewayConfig.PSObject.Properties["retry_upstream_capacity_errors"]
    $hasHttp429Retry = $null -ne $reusableGatewayConfig.PSObject.Properties["http_429_retry"]
    $hasLegacyHttp429Policy = $null -ne $reusableGatewayConfig.PSObject.Properties["http_429_action"]
    $reusableGatewayConfig.listen_host = $ListenHost
    $reusableGatewayConfig.listen_port = $ListenPort
    if ([string]::IsNullOrWhiteSpace([string]$reusableGatewayConfig.health_path)) {
      $reusableGatewayConfig.health_path = "/__codex_retry_gateway/health"
    }
    $existingInterceptRuleMode = if ($null -ne $reusableGatewayConfig.PSObject.Properties["intercept_rule_mode"]) {
      [string]$reusableGatewayConfig.intercept_rule_mode
    } else {
      ""
    }
    $legacyContinuationRuleMode = $existingInterceptRuleMode.Trim().ToLowerInvariant() -eq "continuation_recovery"
    $normalizedInterceptRuleMode = $existingInterceptRuleMode.Trim().ToLowerInvariant()
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["stream_action"] -or [string]::IsNullOrWhiteSpace([string]$reusableGatewayConfig.stream_action)) {
      if ($null -eq $reusableGatewayConfig.PSObject.Properties["stream_action"]) {
        $reusableGatewayConfig | Add-Member -NotePropertyName "stream_action" -NotePropertyValue "continuation_recovery"
      } else {
        $reusableGatewayConfig.stream_action = "continuation_recovery"
      }
    } elseif ($legacyContinuationRuleMode) {
      $reusableGatewayConfig.stream_action = "continuation_recovery"
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["continuation_marker_text"] -or [string]::IsNullOrWhiteSpace([string]$reusableGatewayConfig.continuation_marker_text)) {
      if ($null -eq $reusableGatewayConfig.PSObject.Properties["continuation_marker_text"]) {
        $reusableGatewayConfig | Add-Member -NotePropertyName "continuation_marker_text" -NotePropertyValue "Continue thinking..."
      } else {
        $reusableGatewayConfig.continuation_marker_text = "Continue thinking..."
      }
    }
    $normalizedInterceptRuleMode = if ($legacyContinuationRuleMode) {
      "reasoning_tokens"
    } elseif (@("reasoning_tokens", "final_answer_only_high_xhigh", "none") -contains $normalizedInterceptRuleMode) {
      $normalizedInterceptRuleMode
    } else {
      "reasoning_tokens"
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["intercept_rule_mode"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "intercept_rule_mode" -NotePropertyValue $normalizedInterceptRuleMode
    } else {
      $reusableGatewayConfig.intercept_rule_mode = $normalizedInterceptRuleMode
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["reasoning_match_mode"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "reasoning_match_mode" -NotePropertyValue "formula_518n_minus_2"
    } elseif ([string]$reusableGatewayConfig.reasoning_match_mode -ne "manual") {
      $reusableGatewayConfig.reasoning_match_mode = "formula_518n_minus_2"
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["intercept_streaming"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "intercept_streaming" -NotePropertyValue $true
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["intercept_non_streaming"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "intercept_non_streaming" -NotePropertyValue $true
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["guard_retry_attempts"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "guard_retry_attempts" -NotePropertyValue 5
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["retry_upstream_capacity_errors"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "retry_upstream_capacity_errors" -NotePropertyValue $true
    } else {
      $reusableGatewayConfig.retry_upstream_capacity_errors = [bool]$reusableGatewayConfig.retry_upstream_capacity_errors
    }
    $legacyCapacityAction = if ([bool]$reusableGatewayConfig.retry_upstream_capacity_errors) { "retry_then_pass_through" } else { "pass_through" }
    $capacityErrorAction = Normalize-UpstreamErrorAction `
      -Value (Get-OptionalPropertyValue -Object $reusableGatewayConfig -Name "capacity_error_action") `
      -DefaultValue $legacyCapacityAction
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["capacity_error_action"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "capacity_error_action" -NotePropertyValue $capacityErrorAction
    } else {
      $reusableGatewayConfig.capacity_error_action = $capacityErrorAction
    }
    $http429Action = Normalize-UpstreamErrorAction `
      -Value (Get-OptionalPropertyValue -Object $reusableGatewayConfig -Name "http_429_action") `
      -DefaultValue "retry_then_pass_through"
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["http_429_action"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "http_429_action" -NotePropertyValue $http429Action
    } else {
      $reusableGatewayConfig.http_429_action = $http429Action
    }
    $capacityRetry = if ($hasCapacityRetry) {
      Normalize-RetryPolicy `
        -Value $reusableGatewayConfig.capacity_retry `
        -DefaultEnabled $true `
        -DefaultMaxRetries 36000 `
        -DefaultIntervalMs 30000
    } elseif ($hasLegacyCapacityPolicy) {
      New-LegacyRetryPolicy `
        -Action $capacityErrorAction `
        -GuardRetryAttempts ([long]$reusableGatewayConfig.guard_retry_attempts) `
        -DefaultEnabled $true `
        -DefaultMaxRetries 36000 `
        -DefaultIntervalMs 30000
    } else {
      Normalize-RetryPolicy `
        -Value $null `
        -DefaultEnabled $true `
        -DefaultMaxRetries 36000 `
        -DefaultIntervalMs 30000
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["capacity_retry"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "capacity_retry" -NotePropertyValue $capacityRetry
    } else {
      $reusableGatewayConfig.capacity_retry = $capacityRetry
    }
    $http429Retry = if ($hasHttp429Retry) {
      Normalize-RetryPolicy -Value $reusableGatewayConfig.http_429_retry
    } elseif ($hasLegacyHttp429Policy) {
      New-LegacyRetryPolicy `
        -Action $http429Action `
        -GuardRetryAttempts ([long]$reusableGatewayConfig.guard_retry_attempts)
    } else {
      Normalize-RetryPolicy -Value $null
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["http_429_retry"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "http_429_retry" -NotePropertyValue $http429Retry
    } else {
      $reusableGatewayConfig.http_429_retry = $http429Retry
    }
    $upstreamUnavailableRetry = Normalize-RetryPolicy -Value (Get-OptionalPropertyValue -Object $reusableGatewayConfig -Name "upstream_unavailable_retry")
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["upstream_unavailable_retry"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "upstream_unavailable_retry" -NotePropertyValue $upstreamUnavailableRetry
    } else {
      $reusableGatewayConfig.upstream_unavailable_retry = $upstreamUnavailableRetry
    }
    $http4xxRetry = Normalize-RetryPolicy -Value (Get-OptionalPropertyValue -Object $reusableGatewayConfig -Name "http_4xx_retry")
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["http_4xx_retry"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "http_4xx_retry" -NotePropertyValue $http4xxRetry
    } else {
      $reusableGatewayConfig.http_4xx_retry = $http4xxRetry
    }
    $http5xxRetry = Normalize-RetryPolicy -Value (Get-OptionalPropertyValue -Object $reusableGatewayConfig -Name "http_5xx_retry")
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["http_5xx_retry"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "http_5xx_retry" -NotePropertyValue $http5xxRetry
    } else {
      $reusableGatewayConfig.http_5xx_retry = $http5xxRetry
    }
    $errorMessageRetry = Normalize-RetryPolicy -Value (Get-OptionalPropertyValue -Object $reusableGatewayConfig -Name "error_message_retry") -DefaultEnabled $true -DefaultMaxRetries 10 -DefaultIntervalMs 30000
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["error_message_retry"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "error_message_retry" -NotePropertyValue $errorMessageRetry
    } else {
      $reusableGatewayConfig.error_message_retry = $errorMessageRetry
    }
    $latencyGuard = Normalize-LatencyGuard -Value (Get-OptionalPropertyValue -Object $reusableGatewayConfig -Name "latency_guard")
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["latency_guard"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "latency_guard" -NotePropertyValue $latencyGuard
    } else {
      $reusableGatewayConfig.latency_guard = $latencyGuard
    }
    if (
      $null -eq $reusableGatewayConfig.PSObject.Properties["request_body_limit_bytes"] -or
      [int]$reusableGatewayConfig.request_body_limit_bytes -le 0 -or
      [int]$reusableGatewayConfig.request_body_limit_bytes -eq 10485760
    ) {
      if ($null -eq $reusableGatewayConfig.PSObject.Properties["request_body_limit_bytes"]) {
        $reusableGatewayConfig | Add-Member -NotePropertyName "request_body_limit_bytes" -NotePropertyValue 104857600
      } else {
        $reusableGatewayConfig.request_body_limit_bytes = 104857600
      }
    }
    # 缺失或 JSON null 属性在读取时直接落为非空默认，避免 StrictMode 读取空命令输出的未赋值变量。
    $existingMaxConcurrentRequestsEnabled = Get-OptionalPropertyValue `
      -Object $reusableGatewayConfig `
      -Name "max_concurrent_requests_enabled" `
      -DefaultValue $true
    $maxConcurrentRequestsEnabled = if ($existingMaxConcurrentRequestsEnabled -is [bool]) {
      $existingMaxConcurrentRequestsEnabled
    } else {
      $true
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["max_concurrent_requests_enabled"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "max_concurrent_requests_enabled" -NotePropertyValue $maxConcurrentRequestsEnabled
    } else {
      $reusableGatewayConfig.max_concurrent_requests_enabled = $maxConcurrentRequestsEnabled
    }
    $existingMaxConcurrentRequests = Get-OptionalPropertyValue `
      -Object $reusableGatewayConfig `
      -Name "max_concurrent_requests" `
      -DefaultValue 15
    $isMaxConcurrentRequestsInteger = (
      $existingMaxConcurrentRequests -is [byte] -or
      $existingMaxConcurrentRequests -is [int16] -or
      $existingMaxConcurrentRequests -is [int32] -or
      $existingMaxConcurrentRequests -is [int64] -or
      (
        $existingMaxConcurrentRequests -is [double] -and
        -not [double]::IsNaN([double]$existingMaxConcurrentRequests) -and
        -not [double]::IsInfinity([double]$existingMaxConcurrentRequests) -and
        [math]::Truncate([double]$existingMaxConcurrentRequests) -eq [double]$existingMaxConcurrentRequests
      )
    )
    $maxConcurrentRequests = if (
      $isMaxConcurrentRequestsInteger -and
      $existingMaxConcurrentRequests -ge 1 -and
      $existingMaxConcurrentRequests -le 64
    ) {
      [int]$existingMaxConcurrentRequests
    } else {
      15
    }
    if ($null -eq $reusableGatewayConfig.PSObject.Properties["max_concurrent_requests"]) {
      $reusableGatewayConfig | Add-Member -NotePropertyName "max_concurrent_requests" -NotePropertyValue $maxConcurrentRequests
    } else {
      $reusableGatewayConfig.max_concurrent_requests = $maxConcurrentRequests
    }
    if (
      [string]$reusableGatewayConfig.intercept_rule_mode -ne "none" -and
      (-not [bool]$reusableGatewayConfig.intercept_streaming) -and
      (-not [bool]$reusableGatewayConfig.intercept_non_streaming)
    ) {
      $reusableGatewayConfig.intercept_streaming = $true
      $reusableGatewayConfig.intercept_non_streaming = $true
    }

    $existingGatewayConfigJson = ConvertTo-CanonicalJson -Value $existingGatewayConfig
    $reusableGatewayConfigJson = ConvertTo-CanonicalJson -Value $reusableGatewayConfig
    $gatewayConfigChanged = $existingGatewayConfigJson -cne $reusableGatewayConfigJson
    $gatewayConfigNeedsWrite = $null -eq $previousGatewayConfigContent -or $gatewayConfigChanged

    $gatewayProcessAlive = $false
    $gatewayPidValue = 0
    if (Test-Path -LiteralPath $paths.PidPath) {
      $gatewayPidRaw = (Get-Content -LiteralPath $paths.PidPath -Raw).Trim()
      if ([int]::TryParse($gatewayPidRaw, [ref]$gatewayPidValue)) {
        $gatewayProcessAlive = Test-ProcessAlive -ProcessId $gatewayPidValue
      }
    }
    if ($gatewayProcessAlive) {
      $previousGatewayHealthy = Test-GatewayProcessIdentity -ProcessId $gatewayPidValue -GatewayConfig $existingGatewayConfig
      if (-not $previousGatewayHealthy) {
        Remove-Item -LiteralPath $paths.PidPath -Force -ErrorAction SilentlyContinue
      }
    }

    $managedGatewayBaseUrls = @($requestedGatewayBaseUrl)
    if (
      $existingState -and
      $null -ne $existingState.PSObject.Properties["gateway_base_url"] -and
      -not [string]::IsNullOrWhiteSpace([string]$existingState.gateway_base_url)
    ) {
      $managedGatewayBaseUrls += [string]$existingState.gateway_base_url
    }
    $existingConfigGatewayBaseUrl = Get-GatewayBaseUrlFromConfig -GatewayConfig $existingGatewayConfig
    if (-not [string]::IsNullOrWhiteSpace([string]$existingConfigGatewayBaseUrl)) {
      $managedGatewayBaseUrls += [string]$existingConfigGatewayBaseUrl
    }
    $recoveryBackupUsable =
      (-not [string]::IsNullOrWhiteSpace($recoveryBackupPath)) -and
      (Test-Path -LiteralPath $recoveryBackupPath -PathType Leaf)
    if ((-not $recoveryBackupUsable) -and ($managedGatewayBaseUrls -notcontains $currentBaseUrl)) {
      $backupTimestamp = Get-Date -Format "yyyyMMdd-HHmmss-fff"
      $backupSuffix = 0
      do {
        $backupSuffixText = if ($backupSuffix -eq 0) { "" } else { "-$backupSuffix" }
        $recoveryBackupPath = Join-Path $paths.BackupDir ("config-$backupTimestamp$backupSuffixText.toml")
        $backupSuffix += 1
      } while (Test-Path -LiteralPath $recoveryBackupPath)
      Copy-Item -LiteralPath $CodexConfigPath -Destination $recoveryBackupPath
      $recoveryBackupCreated = $true
    }

    if ($gatewayConfigChanged -and $previousGatewayHealthy) {
      $gatewayLifecycleAttempted = $true
      $temporaryIdentityConfigWritten = $false
      try {
        if (-not (Test-Path -LiteralPath $paths.ConfigPath)) {
          Write-Utf8NoBomFile -Path $paths.ConfigPath -Content $previousGatewayRuntimeConfigContent
          $temporaryIdentityConfigWritten = $true
        }
        & (Join-Path $PSScriptRoot "stop-gateway.ps1") -StateRoot $StateRoot -Quiet
      } finally {
        if ($temporaryIdentityConfigWritten) {
          Remove-Item -LiteralPath $paths.ConfigPath -Force -ErrorAction SilentlyContinue
        }
      }
    }

    if ($gatewayConfigNeedsWrite) {
      Write-JsonFile -Path $paths.ConfigPath -Value $reusableGatewayConfig
      $gatewayConfigWritten = $true
    }

    if ($currentBaseUrl -ne $requestedGatewayBaseUrl) {
      Set-CodexProviderBaseUrl `
        -CodexConfigPath $CodexConfigPath `
        -ProviderName $providerContext.ProviderName `
        -NewBaseUrl $requestedGatewayBaseUrl
      $providerConfigWritten = $true
    }

    $gatewayLifecycleChanged = (-not $previousGatewayHealthy) -or $gatewayConfigChanged
    if ($gatewayLifecycleChanged) {
      $gatewayLifecycleAttempted = $true
      & (Join-Path $PSScriptRoot "start-gateway.ps1") `
        -StateRoot $StateRoot `
        -ConfigPath $paths.ConfigPath `
        -LogPath $paths.LogPath
    }

    $statePayload = [ordered]@{
      installed_at        = if ($existingState -and $existingState.installed_at) { [string]$existingState.installed_at } else { (Get-Date).ToString("o") }
      last_started_at     = if ($gatewayLifecycleChanged) { (Get-Date).ToString("o") } elseif ($existingState -and $existingState.last_started_at) { [string]$existingState.last_started_at } elseif ($existingState -and $existingState.installed_at) { [string]$existingState.installed_at } else { (Get-Date).ToString("o") }
      codex_config_path   = $CodexConfigPath
      provider_name       = $providerContext.ProviderName
      original_base_url   = $originalBaseUrl
      gateway_base_url    = $requestedGatewayBaseUrl
      gateway_config_path = $paths.ConfigPath
      gateway_log_path    = $paths.LogPath
      gateway_pid_path    = $paths.PidPath
      latest_backup_path  = $recoveryBackupPath
      state_root          = $paths.StateRoot
    }
    $existingStateJson = if ($existingState) { $existingState | ConvertTo-Json -Depth 20 -Compress } else { "" }
    $statePayloadJson = $statePayload | ConvertTo-Json -Depth 20 -Compress
    if ($existingStateJson -cne $statePayloadJson) {
      Write-JsonFile -Path $paths.StatePath -Value $statePayload
      $stateWritten = $true
    }
  } catch {
    $launchError = $_
    $rollbackErrors = New-Object System.Collections.Generic.List[string]

    if ($gatewayLifecycleAttempted) {
      try {
        & (Join-Path $PSScriptRoot "stop-gateway.ps1") -StateRoot $StateRoot -Quiet
      } catch {
        $rollbackErrors.Add($_.Exception.Message)
      }
    }

    if ($providerConfigWritten) {
      try {
        Write-Utf8NoBomFile -Path $CodexConfigPath -Content $previousCodexConfigContent
      } catch {
        $rollbackErrors.Add($_.Exception.Message)
      }
    }

    if ($gatewayConfigWritten) {
      try {
        if ($null -eq $previousGatewayConfigContent) {
          Remove-Item -LiteralPath $paths.ConfigPath -Force -ErrorAction SilentlyContinue
        } else {
          Write-Utf8NoBomFile -Path $paths.ConfigPath -Content $previousGatewayConfigContent
        }
      } catch {
        $rollbackErrors.Add($_.Exception.Message)
      }
    }

    if ($stateWritten) {
      try {
        if ($null -eq $previousStateContent) {
          Remove-Item -LiteralPath $paths.StatePath -Force -ErrorAction SilentlyContinue
        } else {
          Write-Utf8NoBomFile -Path $paths.StatePath -Content $previousStateContent
        }
      } catch {
        $rollbackErrors.Add($_.Exception.Message)
      }
    }

    if ($recoveryBackupCreated) {
      try {
        Remove-Item -LiteralPath $recoveryBackupPath -Force -ErrorAction Stop
      } catch {
        $rollbackErrors.Add($_.Exception.Message)
      }
    }

    if ($gatewayLifecycleAttempted -and $previousGatewayHealthy) {
      $temporaryRollbackConfigWritten = $false
      try {
        if (-not (Test-Path -LiteralPath $paths.ConfigPath)) {
          Write-Utf8NoBomFile -Path $paths.ConfigPath -Content $previousGatewayRuntimeConfigContent
          $temporaryRollbackConfigWritten = $true
        }
        & (Join-Path $PSScriptRoot "start-gateway.ps1") `
          -StateRoot $StateRoot `
          -ConfigPath $paths.ConfigPath `
          -LogPath $paths.LogPath `
          -RestartIfRunning
      } catch {
        $rollbackErrors.Add($_.Exception.Message)
      } finally {
        if ($temporaryRollbackConfigWritten) {
          try {
            Remove-Item -LiteralPath $paths.ConfigPath -Force -ErrorAction Stop
          } catch {
            $rollbackErrors.Add($_.Exception.Message)
          }
        }
      }
    }

    if ($rollbackErrors.Count -gt 0) {
      throw ("Gateway launch failed: {0}`nRollback errors: {1}" -f $launchError.Exception.Message, ($rollbackErrors -join " | "))
    }
    throw $launchError
  }
}

$effectiveGatewayConfig = Read-JsonFile -Path $paths.ConfigPath
$effectiveGatewayBaseUrl = Get-GatewayBaseUrlFromConfig -GatewayConfig $effectiveGatewayConfig
if ([string]::IsNullOrWhiteSpace([string]$effectiveGatewayBaseUrl)) {
  $effectiveGatewayBaseUrl = $requestedGatewayBaseUrl
}

$uiUrl = $effectiveGatewayBaseUrl + "/__codex_retry_gateway/ui"
if (-not $NoOpen) {
  Start-Process $uiUrl | Out-Null
}

Write-Output "Codex Retry Gateway UI is ready"
Write-Output "mode=$mode"
Write-Output "ui=$uiUrl"
Write-Output "gateway=$effectiveGatewayBaseUrl"
