# 批57 T2：一次性只读 UIA 探针（排障专用，不复制 worker 判定逻辑）。
# 方式：本机拉起 win/uia_worker.ps1 → 经 stdin 发一条 probe 请求 → 原样打印单行 JSON。
# 正文/Token 永不入 argv；本脚本只接收 PID / exeRoot / chatTitle 三个诊断参数。
# 用法：powershell -NoProfile -STA -ExecutionPolicy Bypass -File win/uia_probe.ps1 [-ProcessId <int>] [-ExeRoot <dir>] [-ChatTitle <title>]
# 退出码：0=probe ok；1=probe 报告失败（见输出 errorCode）；3=worker 不可用/超时。
[CmdletBinding()]
param(
  [int]$ProcessId = 0,
  [string]$ExeRoot = '',
  [string]$ChatTitle = ''
)
$ErrorActionPreference = 'Stop'
$utf8 = New-Object System.Text.UTF8Encoding($false)
[Console]::OutputEncoding = $utf8

function Emit-Fail([string]$code) {
  [Console]::Out.WriteLine((ConvertTo-Json -InputObject @{ ok = $false; errorCode = $code } -Compress -Depth 4))
  exit 3
}

$worker = Join-Path $PSScriptRoot 'uia_worker.ps1'
if (-not (Test-Path -LiteralPath $worker)) { Emit-Fail 'worker_missing' }
$psExe = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
if (-not (Test-Path -LiteralPath $psExe)) { Emit-Fail 'worker_missing' }

$psi = New-Object System.Diagnostics.ProcessStartInfo
$psi.FileName = $psExe
$psi.Arguments = '-NoProfile -STA -ExecutionPolicy Bypass -File "' + $worker + '"'
$psi.UseShellExecute = $false
$psi.RedirectStandardInput = $true
$psi.RedirectStandardOutput = $true
$psi.RedirectStandardError = $true
$psi.CreateNoWindow = $true
$psi.StandardOutputEncoding = $utf8
$psi.StandardErrorEncoding = $utf8

$proc = New-Object System.Diagnostics.Process
$proc.StartInfo = $psi
try {
  [void]$proc.Start()
} catch {
  Emit-Fail 'worker_start_failed'
}

$request = ConvertTo-Json -InputObject @{
  id = 1
  op = 'probe'
  payload = @{ pid = $ProcessId; exeRoot = $ExeRoot; chatTitle = $ChatTitle }
} -Compress -Depth 6

$line = $null
try {
  $writer = New-Object System.IO.StreamWriter($proc.StandardInput.BaseStream, $utf8)
  $writer.WriteLine($request)
  $writer.Flush()
  # P3-10：stderr 异步排空，防重定向缓冲写满阻塞 worker
  $errTask = $proc.StandardError.ReadToEndAsync()
  $readTask = $proc.StandardOutput.ReadLineAsync()
  if (-not $readTask.Wait(30000)) { $line = $null } else { $line = $readTask.Result }
} catch {
  $line = $null
}
try { $proc.StandardInput.Close() } catch { }
if (-not $proc.WaitForExit(1500)) { try { $proc.Kill() } catch { } }
try { $proc.Dispose() } catch { }

if ([string]::IsNullOrWhiteSpace($line)) { Emit-Fail 'worker_timeout' }
# P2-5：直接输出内层 probe 对象（与 README 顶层字段一致），不再包 { id, probe }
$obj = $null
try { $obj = ConvertFrom-Json -InputObject $line } catch { $obj = $null }
$inner = $null
try { $inner = $obj.probe } catch { $inner = $null }
if ($null -eq $inner) { Emit-Fail 'worker_timeout' }
[Console]::Out.WriteLine((ConvertTo-Json -InputObject $inner -Compress -Depth 6))
if ($inner.ok -eq $true) { exit 0 }
exit 1
