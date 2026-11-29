# ==========================================================
#  Hachimi DeepSeek 一键编排
#  1) 检测并在需要时自动启动 dsh Web
#  2) 检测并在需要时启动本地适配器
#  3) 幂等注册 provider 并验证
#  由「启动代理.cmd」调用，也可直接以 PowerShell 运行。
# ==========================================================
param(
    [int]$Port = 3080,
    [int]$ProxyPort = 15721
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
# cmd 已切到 UTF-8 代码页，输出统一为 UTF-8，避免中文提示乱码
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
$Root = $PSScriptRoot

function Test-TcpPort {
    param([int]$TargetPort)
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $client.BeginConnect('127.0.0.1', $TargetPort, $null, $null)
        if (-not $iar.AsyncWaitHandle.WaitOne(400, $false)) { return $false }
        $client.EndConnect($iar)
        return $true
    } catch { return $false }
    finally { $client.Dispose() }
}

function Wait-TcpPort {
    param([int]$TargetPort, [int]$TimeoutSec = 90)
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        if (Test-TcpPort $TargetPort) { return $true }
        Start-Sleep -Milliseconds 500
    }
    return $false
}

function Wait-DshRpc {
    param([int]$TargetPort, [int]$TimeoutSec = 90)
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        try {
            $body = @{
                type    = 'client-request'
                rpcId   = [guid]::NewGuid().ToString('N')
                method  = 'llm.providers'
                payload = @{}
            } | ConvertTo-Json -Depth 10
            $resp = Invoke-WebRequest `
                -Uri "http://127.0.0.1:$TargetPort/api/llm.providers" `
                -Method Post -ContentType 'application/json' `
                -Body ([System.Text.Encoding]::UTF8.GetBytes($body)) `
                -TimeoutSec 5 -UseBasicParsing
            $env = $resp.Content | ConvertFrom-Json
            if ($env.result.ok) { return $true }
        } catch { }
        Start-Sleep -Milliseconds 500
    }
    return $false
}

function Find-DshBin {
    $runtimeRoot = Join-Path $env:LOCALAPPDATA 'TT-Switch-Harness'
    $dirs = Get-ChildItem -LiteralPath $runtimeRoot -Directory -Filter 'runtime-*' -ErrorAction SilentlyContinue
    foreach ($d in ($dirs | Sort-Object LastWriteTime -Descending)) {
        $bin = Join-Path $d.FullName 'node_modules\@deepseek-ai\dsh\lib\bin.js'
        if (Test-Path -LiteralPath $bin) { return $bin }
    }
    return $null
}

$node = (Get-Command node -ErrorAction Stop).Source
Write-Host "== Hachimi DeepSeek 一键启动 =="
Write-Host "   Node:  $node"
Write-Host ""

# ---------- 1) dsh Web ----------
if (Test-TcpPort $Port) {
    Write-Host " [1/3] dsh Web 已在 http://127.0.0.1:$Port 运行"
} else {
    Write-Host " [1/3] dsh Web 未运行，正在自动启动..."
    $bin = Find-DshBin
    if ($bin) {
        $argList = @('--expose-internals', "`"$bin`"", 'web', '--no-open', '--port', "$Port")
        $dshProc = Start-Process -FilePath $node -ArgumentList $argList -WorkingDirectory $Root -PassThru
    } else {
        $dshCmd = Get-Command dsh -ErrorAction SilentlyContinue
        if (-not $dshCmd) {
            throw "未找到 dsh 运行时：%LOCALAPPDATA%\TT-Switch-Harness\runtime-* 下缺少 @deepseek-ai/dsh，且全局没有 dsh 命令。请先运行 01-Install-DeepSeek-Harness.cmd。"
        }
        $dshProc = Start-Process -FilePath $dshCmd.Source -ArgumentList @('web', '--no-open', '--port', "$Port") -WorkingDirectory $Root -PassThru
    }
    if (-not (Wait-TcpPort $Port 90)) {
        throw "dsh Web 启动超时（端口 $Port 未监听），PID=$($dshProc.Id)。请查看新窗口中的报错。"
    }
    Write-Host "       dsh Web 已自动启动 (PID $($dshProc.Id), http://127.0.0.1:$Port)"
}
if (-not (Wait-DshRpc $Port 90)) {
    throw "dsh Web 端口已监听，但 RPC 未就绪（/api/llm.providers）。"
}

# ---------- 2) 本地适配器 ----------
if (Test-TcpPort $ProxyPort) {
    Write-Host " [2/3] 适配器已在 http://127.0.0.1:$ProxyPort/v1 运行"
} else {
    Write-Host " [2/3] 正在启动本地适配器..."
    $argList = @("`"$Root\server.mjs`"", '--port', "$ProxyPort")
    $proxyProc = Start-Process -FilePath $node -ArgumentList $argList -WorkingDirectory $Root -PassThru
    if (-not (Wait-TcpPort $ProxyPort 30)) {
        throw "适配器启动超时（端口 $ProxyPort 未监听），PID=$($proxyProc.Id)。"
    }
    Write-Host "       适配器已启动 (PID $($proxyProc.Id), http://127.0.0.1:$ProxyPort/v1)"
}

# ---------- 3) 注册 provider ----------
Write-Host " [3/3] 正在注册/校验 provider ..."
& (Join-Path $Root '接入dsh.ps1') -Port $Port -ProxyPort $ProxyPort

Write-Host ""
Write-Host "============================================================"
Write-Host " 就绪：dsh Web http://127.0.0.1:$Port  |  适配器 http://127.0.0.1:$ProxyPort/v1"
Write-Host " 在 dsh Web「设置 → 模型」选择「Hachimi DeepSeek」。"
Write-Host " 服务运行在各自独立窗口，关闭本窗口不会影响它们。"
Write-Host "============================================================"
