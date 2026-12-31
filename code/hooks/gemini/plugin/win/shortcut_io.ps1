# 批57 T2：.lnk COM 读写 helper（契约 A）。单请求单响应：只读 stdin 一行 JSON，输出一行 JSON。
# op ∈ special_folders | read | write；正文/Token 永不入 argv；缺口径错误只回短错误码。
[CmdletBinding()] param()
$ErrorActionPreference = 'Stop'
$utf8 = New-Object System.Text.UTF8Encoding($false)
$script:In = New-Object System.IO.StreamReader([Console]::OpenStandardInput(), $utf8)
$script:Out = New-Object System.IO.StreamWriter([Console]::OpenStandardOutput(), $utf8)
$script:Out.AutoFlush = $true
function Out-Json($o) { $script:Out.WriteLine((ConvertTo-Json -InputObject $o -Compress -Depth 6)) }
function Fail([string]$code, [string]$detail) {
  Out-Json @{ ok = $false; code = $code; detail = $detail }
  $script:Out.Flush()
  exit 1
}
try {
  $line = $script:In.ReadLine()
  if ([string]::IsNullOrWhiteSpace($line)) { Fail 'bad_request' 'empty_stdin' }
  $req = $null
  try { $req = ConvertFrom-Json -InputObject $line } catch { Fail 'bad_request' 'bad_json' }
  $op = ''
  try { $op = [string]$req.op } catch { $op = '' }
  $sh = $null
  try { $sh = New-Object -ComObject WScript.Shell } catch { Fail 'com_unavailable' 'wscript_shell' }
  if ($op -eq 'special_folders') {
    $desktop = ''
    $startMenu = ''
    try { $desktop = [string]$sh.SpecialFolders.Item('Desktop') } catch { $desktop = '' }
    try { $startMenu = [string]$sh.SpecialFolders.Item('StartMenu') } catch { $startMenu = '' }
    if (-not $desktop) { $desktop = [Environment]::GetFolderPath('Desktop') }
    if (-not $startMenu) { $startMenu = [Environment]::GetFolderPath('StartMenu') }
    Out-Json @{ ok = $true; desktop = $desktop; startMenu = $startMenu }
    exit 0
  }
  $path = ''
  try { $path = [string]$req.path } catch { $path = '' }
  if (-not $path) { Fail 'bad_request' 'missing_path' }
  if ($op -eq 'read') {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) { Fail 'shortcut_missing' 'not_found' }
    $sc = $null
    try { $sc = $sh.CreateShortcut($path) } catch { Fail 'shortcut_unreadable' 'create_shortcut' }
    Out-Json @{
      ok = $true
      targetPath = [string]$sc.TargetPath
      arguments = [string]$sc.Arguments
      iconLocation = [string]$sc.IconLocation
      workingDirectory = [string]$sc.WorkingDirectory
    }
    exit 0
  }
  if ($op -eq 'write') {
    $parent = Split-Path -Parent $path
    if (-not $parent -or -not (Test-Path -LiteralPath $parent -PathType Container)) { Fail 'bad_path' 'parent_missing' }
    $targetPath = ''
    try { $targetPath = [string]$req.targetPath } catch { $targetPath = '' }
    if (-not $targetPath) { Fail 'bad_request' 'missing_target' }
    $rawArgs = $null
    try { $rawArgs = $req.arguments } catch { $rawArgs = $null }
    if ($null -ne $rawArgs -and $rawArgs -isnot [string]) { Fail 'bad_request' 'arguments_not_string' }
    $argsValue = ''
    if ($rawArgs -is [string]) { $argsValue = $rawArgs }
    $sc = $null
    try { $sc = $sh.CreateShortcut($path) } catch { Fail 'shortcut_unwritable' 'create_shortcut' }
    try {
      $sc.TargetPath = $targetPath
      # P3：仅当传入键才改 arguments / workingDirectory / iconLocation，勿把未传键清空
      if ($null -ne $rawArgs) { $sc.Arguments = $argsValue }
      $rawWd = $null
      try { $rawWd = $req.workingDirectory } catch { $rawWd = $null }
      if ($null -ne $rawWd) {
        if ($rawWd -isnot [string]) { Fail 'bad_request' 'working_directory_not_string' }
        $sc.WorkingDirectory = $rawWd
      }
      $rawIcon = $null
      try { $rawIcon = $req.iconLocation } catch { $rawIcon = $null }
      if ($null -ne $rawIcon) {
        if ($rawIcon -isnot [string]) { Fail 'bad_request' 'icon_not_string' }
        # P3：空/纯空白跳过，勿用 SetIconLocation("") 写入空图标
        if (-not [string]::IsNullOrWhiteSpace($rawIcon)) { $sc.IconLocation = $rawIcon }
      }
      $sc.Save()
    } catch { Fail 'shortcut_unwritable' 'save_failed' }
    Out-Json @{ ok = $true }
    exit 0
  }
  Fail 'bad_request' 'unknown_op'
} finally {
  try { if ($sc) { [void][System.Runtime.InteropServices.Marshal]::ReleaseComObject($sc) } } catch { }
  try { if ($sh) { [void][System.Runtime.InteropServices.Marshal]::ReleaseComObject($sh) } } catch { }
  try { $script:Out.Flush() } catch { }
  try { $script:In.Dispose() } catch { }
  try { $script:Out.Dispose() } catch { }
}
