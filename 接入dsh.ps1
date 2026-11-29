# ============================================================
#  Hachimi DeepSeek -> DeepSeek Harness 一键接入
# ============================================================
#  Prerequisite: DeepSeek Harness Web is running on 127.0.0.1:3080
#  Usage:
#    powershell -ExecutionPolicy Bypass -File 接入dsh.ps1
#    powershell -ExecutionPolicy Bypass -File 接入dsh.ps1 -Port 3081 -ProxyPort 15722
#
#  This script is idempotent: it only adds/overwrites the
#  'hachimi-deepseek' provider and does not touch other providers.
# ============================================================
param(
    [int]$Port = 3080,
    [int]$ProxyPort = 15721
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
$base = "http://127.0.0.1:$Port/api"

function Invoke-DshRpc {
    param([string]$Method, $Payload)

    $body = @{
        type    = "client-request"
        rpcId   = [guid]::NewGuid().ToString("N")
        method  = $Method
        payload = $Payload
    } | ConvertTo-Json -Depth 40

    $bodyBytes = [System.Text.Encoding]::UTF8.GetBytes($body)
    try {
        $resp = Invoke-WebRequest `
            -Uri "$base/$Method" `
            -Method Post `
            -ContentType "application/json" `
            -Body $bodyBytes `
            -TimeoutSec 120 `
            -UseBasicParsing
    } catch {
        Write-Host ""
        $status = $null
        try { $status = [int]$_.Exception.Response.StatusCode } catch {}
        if ($status -eq 401) {
            Write-Host "Connected to $base but got 401 Unauthorized." -ForegroundColor Red
            Write-Host "Your dsh Web API requires browser token login. Use dsh 0.1.1-rc.2." -ForegroundColor Yellow
        } else {
            Write-Host "Cannot connect to $base" -ForegroundColor Red
            Write-Host "Start DeepSeek Harness Web first, or use -Port to specify the correct port." -ForegroundColor Yellow
        }
        Write-Host "Detail: $($_.Exception.Message)" -ForegroundColor DarkGray
        exit 1
    }

    $env = $resp.Content | ConvertFrom-Json
    if (-not $env.result.ok) {
        $err = $env.result.error
        throw "RPC $Method failed: $($err.code) $($err.message)"
    }
    return $env.result.value
}

Write-Host "== Hachimi DeepSeek -> dsh =="
Write-Host "   harness: $base"
Write-Host "   proxy:   http://127.0.0.1:$ProxyPort/v1"
Write-Host ""

# 1) Credential (upstream requires no auth; dummy value satisfies dsh schema)
Invoke-DshRpc "credentials.set" @{ ref = "HACHIMI_API_KEY"; value = "no-key-required" } | Out-Null
Write-Host " [1/3] credential HACHIMI_API_KEY written" -ForegroundColor Green

# 2) Provider definition
$provider = @{
    displayName         = "Hachimi DeepSeek"
    apiKeyEnv           = "HACHIMI_API_KEY"
    api                 = "openai-completions"
    baseURL             = "http://127.0.0.1:$ProxyPort/v1"
    streamIdleTimeoutMs = 600000
    retryPolicy         = @{
        mode       = "normal"
        maxRetries = 3
        backoff    = @{
            initialDelayMs = 500
            maxDelayMs     = 10000
            jitterRatio    = 0.1
        }
    }
    models              = @(
        @{
            id            = "deepseek-v4.1-flash-1017"
            name          = "DeepSeek V4.1 Flash (Hachimi)"
            contextWindow = 131072
            maxTokens     = 4096
            input         = @("text")
        }
    )
}

Invoke-DshRpc "settings.mutate" @{
    ns  = "llm-pi-ai"
    ops = @(@{ op = "set"; path = @("providers", "hachimi-deepseek"); value = $provider })
} | Out-Null
Write-Host " [2/3] provider 'hachimi-deepseek' registered" -ForegroundColor Green

# 3) Verify
$providers = Invoke-DshRpc "llm.providers" @{}
$hit = $providers.providers | Where-Object { $_.provider -eq "hachimi-deepseek" }
if ($null -eq $hit -or -not $hit.active) {
    Write-Host " [3/3] verification failed: hachimi-deepseek is not active" -ForegroundColor Red
    exit 1
}
Write-Host " [3/3] verification passed: hachimi-deepseek active=$($hit.active)" -ForegroundColor Green

Write-Host ""
Write-Host "============================================================"
Write-Host " Done. In dsh Web UI (Settings -> Models) select"
Write-Host " 'Hachimi DeepSeek' / 'DeepSeek V4.1 Flash (Hachimi)'."
Write-Host " Keep the adapter process (node server.mjs) running while using the model."
Write-Host "============================================================"
