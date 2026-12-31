# 批57 T2：Gemini 桌面端常驻 STA UIA worker（契约 A：probe / deliver / ping）。
# 协议：stdin 每行 JSON { id, op, payload } → stdout 每行 JSON；EOF 即退；正文只走 stdin；诊断只写 stderr。
[CmdletBinding()] param()
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes, System.Windows.Forms
$cs = @'
using System;
using System.Runtime.InteropServices;
public static class UiaWin32 {
  [DllImport("user32.dll")] public static extern IntPtr GetForegroundWindow();
  [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr hWnd);
  [DllImport("user32.dll")] public static extern bool ShowWindow(IntPtr hWnd, int nCmdShow);
  [DllImport("user32.dll")] public static extern bool IsIconic(IntPtr hWnd);
  [DllImport("user32.dll")] public static extern uint GetClipboardSequenceNumber();
  [DllImport("user32.dll", EntryPoint = "GetWindowLongPtrW")] public static extern IntPtr GetWindowLongPtr(IntPtr hWnd, int nIndex);
  [DllImport("user32.dll")] public static extern void keybd_event(byte bVk, byte bScan, uint dwFlags, UIntPtr dwExtraInfo);
  [DllImport("dwmapi.dll")] public static extern int DwmGetWindowAttribute(IntPtr hwnd, int attr, out int value, int size);
}
'@
Add-Type -TypeDefinition $cs
$utf8 = New-Object System.Text.UTF8Encoding($false)
$script:In = New-Object System.IO.StreamReader([Console]::OpenStandardInput(), $utf8)
$script:Out = New-Object System.IO.StreamWriter([Console]::OpenStandardOutput(), $utf8)
$script:Out.AutoFlush = $true
function Out-Json($o) { $script:Out.WriteLine((ConvertTo-Json -InputObject $o -Compress -Depth 8)) }
function Norm([string]$s) { if ($null -eq $s) { return '' }; return (($s -replace '\s+', ' ').Trim().ToLowerInvariant()) }
function Norm-Text([string]$s) { if ($null -eq $s) { return '' }; return (($s -replace "`r", '').TrimEnd()) }
function Ok-Obj([string]$mode, [bool]$used) { return @{ ok = $true; mode = $mode; usedFallback = $used } }
function Fail-Obj([string]$code, [string]$detail, [bool]$retryable) { return @{ ok = $false; code = $code; detail = $detail; retryable = $retryable } }
# >>> send-select-test-begin
$SEND_LABELS = @('send', 'send message', 'send prompt', '发送', '发送消息', '提交', '送信')
$STOP_LABELS = @('stop', 'stop response', 'stop generating', 'stop generation', '停止', '停止生成', '停止回复', '生成を停止')
$SEND_DENY = @('mic', 'audio', 'voice', 'upload', 'attach', 'file', 'plus', 'add', 'tool', 'menu', 'setting', 'more', 'emoji', 'feedback', 'form', 'search', 'report')
function Test-SendLike($b) {
  if (-not $b.Enabled) { return $false }
  foreach ($k in $SEND_DENY) { if ($b.Name -match $k -or $b.AutoId -match $k) { return $false } }
  return (($SEND_LABELS -contains $b.Name) -or ($b.AutoId -match 'send|submit')) }
function Test-StopLike($b) { return (($STOP_LABELS -contains $b.Name) -or ($b.AutoId -match 'stop|cancel')) }
function Test-Busy($btns) { foreach ($b in $btns) { if ($b.Enabled -and (Test-StopLike $b)) { return $true } }; return $false }
function Find-Send($btns, $inputEl) {
  try { $ir = $inputEl.Current.BoundingRectangle } catch { return $null }
  $best = $null
  $dist = [double]::MaxValue
  foreach ($b in $btns) {
    if (-not (Test-SendLike $b)) { continue }
    $r = $b.Rect
    if ($r.Width -le 0 -or $r.Height -le 0) { continue }
    if ($r.Top -lt ($ir.Top - 60) -or $r.Bottom -gt ($ir.Bottom + 90)) { continue }
    if ($r.Left -lt ($ir.Left + $ir.Width / 3)) { continue }
    $d = [Math]::Abs($r.Left - $ir.Right) + [Math]::Abs((($r.Top + $r.Bottom) / 2) - (($ir.Top + $ir.Bottom) / 2))
    if ($d -lt $dist) { $dist = $d; $best = $b } }
  return $best }
# <<< send-select-test-end
function Get-MainPid($p) {
  $explicit = 0
  try { if ($p -and $p.pid) { $explicit = [int]$p.pid } } catch { $explicit = 0 }
  if ($explicit -gt 0) {
    if (-not (Get-Process -Id $explicit -ErrorAction SilentlyContinue)) { return @{ ok = $false; pid = 0; a11y = $false; code = 'window_unavailable' } }
    $a11y = $false
    try { $ci = Get-CimInstance Win32_Process -Filter ('ProcessId=' + $explicit) -ErrorAction SilentlyContinue; if ($ci -and (([string]$ci.CommandLine) -match '--force-renderer-accessibility')) { $a11y = $true } } catch { }
    return @{ ok = $true; pid = $explicit; a11y = $a11y; code = $null } }
  $root = ''
  try { if ($p -and $p.exeRoot) { $root = ([string]$p.exeRoot).Trim() } } catch { $root = '' }
  if ($root -match '(?i)\.exe$') { $root = Split-Path -Parent $root }
  $root = $root.TrimEnd('\')
  $procs = @()
  try { $procs = @(Get-CimInstance Win32_Process -Filter "Name='Gemini.exe'" -ErrorAction SilentlyContinue) } catch { $procs = @() }
  $hit = @($procs | Where-Object { ([string]$_.CommandLine) -notmatch '(^|\s)--type=' -and (-not $root -or ([string]$_.ExecutablePath) -like ($root + '\*') -or ([string]$_.CommandLine) -like ('*' + $root + '*')) })
  if ($hit.Count -eq 0) { return @{ ok = $false; pid = 0; a11y = $false; code = 'window_unavailable' } }
  if ($hit.Count -gt 1) { return @{ ok = $false; pid = 0; a11y = $false; code = 'window_ambiguous' } }
  $a11y = (([string]$hit[0].CommandLine) -match '--force-renderer-accessibility')
  return @{ ok = $true; pid = [int]$hit[0].ProcessId; a11y = $a11y; code = $null } }
function Get-Windows([int]$procId) {
  $list = @()
  $rootEl = [System.Windows.Automation.AutomationElement]::RootElement
  $cond = New-Object System.Windows.Automation.PropertyCondition([System.Windows.Automation.AutomationElement]::ProcessIdProperty, $procId)
  try { $kids = $rootEl.FindAll([System.Windows.Automation.TreeScope]::Children, $cond) } catch { return ,$list }
  foreach ($el in $kids) {
    try {
      $cur = $el.Current
      if ($cur.ClassName -ne 'Chrome_WidgetWin_1' -or $cur.IsOffscreen) { continue }
      $hwnd = [IntPtr]$cur.NativeWindowHandle
      if ($hwnd -eq [IntPtr]::Zero) { continue }
      $cloaked = 0
      try { [void][UiaWin32]::DwmGetWindowAttribute($hwnd, 14, [ref]$cloaked, 4) } catch { }
      if ($cloaked -ne 0) { continue }
      if (([UiaWin32]::GetWindowLongPtr($hwnd, -20).ToInt64() -band 0x80) -ne 0) { continue }
      $r = $cur.BoundingRectangle
      if ($r.Width -le 0 -or $r.Height -le 0) { continue }
      if ($r.Width -le 620 -and $r.Height -le 560) { continue }
      $list += [pscustomobject]@{ El = $el; Hwnd = $hwnd } } catch { } }
  return ,$list }
function Get-VP($el) { try { $vp = $null; if ($el.TryGetCurrentPattern([System.Windows.Automation.ValuePattern]::Pattern, [ref]$vp)) { return $vp } } catch { }; return $null }
function Read-Input($el) {
  if (-not $el) { return '' }
  try { if (([string]$el.Current.ClassName) -match '(^|\s)ql-blank(\s|$)') { return '' } } catch { }
  $vp = Get-VP $el
  if ($vp) { try { return [string]$vp.Current.Value } catch { } }
  try { $tp = $null; if ($el.TryGetCurrentPattern([System.Windows.Automation.TextPattern]::Pattern, [ref]$tp)) { return [string]$tp.DocumentRange.GetText(4096) } } catch { }
  return '' }
function Find-Input($winEl) {
  $best = $null
  $bestArea = -1.0
  $cond = New-Object System.Windows.Automation.PropertyCondition([System.Windows.Automation.AutomationElement]::ControlTypeProperty, [System.Windows.Automation.ControlType]::Edit)
  try { $edits = $winEl.FindAll([System.Windows.Automation.TreeScope]::Descendants, $cond) } catch { return $null }
  foreach ($e in $edits) {
    try {
      if ($e.Current.IsOffscreen -or -not (Get-VP $e)) { continue }
      $r = $e.Current.BoundingRectangle
      $area = [double]$r.Width * [double]$r.Height
      if ($area -gt $bestArea) { $best = $e; $bestArea = $area } } catch { } }
  return $best }
function Get-Buttons($winEl) {
  $out = @()
  $cond = New-Object System.Windows.Automation.PropertyCondition([System.Windows.Automation.AutomationElement]::ControlTypeProperty, [System.Windows.Automation.ControlType]::Button)
  try { $btns = $winEl.FindAll([System.Windows.Automation.TreeScope]::Descendants, $cond) } catch { return ,$out }
  foreach ($b in $btns) {
    try {
      $cur = $b.Current
      if ($cur.IsOffscreen) { continue }
      $out += [pscustomobject]@{ El = $b; Name = (Norm $cur.Name); AutoId = ([string]$cur.AutomationId).ToLowerInvariant(); Enabled = [bool]$cur.IsEnabled; Rect = $cur.BoundingRectangle } } catch { } }
  return ,$out }
function Get-Sidebar($winEl) { try { $r = $winEl.Current.BoundingRectangle } catch { return $null }; if ($r.Width -le 0) { return $null }; return [pscustomobject]@{ Left = $r.Left; Right = ($r.Left + $r.Width * 0.4) } }
function In-Sidebar($e, $side) { try { $b = $e.Current.BoundingRectangle; return ($b.Width -gt 0 -and $b.Left -ge ($side.Left - 4) -and $b.Right -le ($side.Right + 4)) } catch { return $false } }
function Find-Chat($winEl, [string]$title) {
  $want = Norm $title
  $out = @()
  $fuzzy = @()
  if (-not $want) { return ,$out }
  $side = Get-Sidebar $winEl
  if ($null -eq $side) { return ,$out }
  foreach ($ct in @([System.Windows.Automation.ControlType]::ListItem, [System.Windows.Automation.ControlType]::TreeItem)) {
    $cond = New-Object System.Windows.Automation.PropertyCondition([System.Windows.Automation.AutomationElement]::ControlTypeProperty, $ct)
    try { foreach ($e in $winEl.FindAll([System.Windows.Automation.TreeScope]::Descendants, $cond)) { try { if (-not (In-Sidebar $e $side)) { continue }; $n = Norm $e.Current.Name; if ($n -eq $want) { $out += $e } elseif ($n.StartsWith($want) -or $n.Contains($want)) { $fuzzy += $e } } catch { } } } catch { } }
  if ($out.Count -eq 0) {
    foreach ($ct in @([System.Windows.Automation.ControlType]::Button, [System.Windows.Automation.ControlType]::Hyperlink)) {
      $cond = New-Object System.Windows.Automation.PropertyCondition([System.Windows.Automation.AutomationElement]::ControlTypeProperty, $ct)
      try { foreach ($e in $winEl.FindAll([System.Windows.Automation.TreeScope]::Descendants, $cond)) { try { if (-not (In-Sidebar $e $side)) { continue }; $n = Norm $e.Current.Name; $hit = ($n -eq $want); $sub = ($n.StartsWith($want) -or $n.Contains($want)); if (-not $hit -and -not $sub) { continue }; $sp = $null; $ip = $null; if ($e.TryGetCurrentPattern([System.Windows.Automation.SelectionItemPattern]::Pattern, [ref]$sp) -or $e.TryGetCurrentPattern([System.Windows.Automation.InvokePattern]::Pattern, [ref]$ip)) { if ($hit) { $out += $e } else { $fuzzy += $e } } } catch { } } } catch { } } }
  if ($out.Count -eq 0 -and $fuzzy.Count -gt 0) { $out = $fuzzy }
  return ,$out }
function Test-Selected($el) {
  try { $sp = $null; if ($el.TryGetCurrentPattern([System.Windows.Automation.SelectionItemPattern]::Pattern, [ref]$sp)) { if ([bool]$sp.Current.IsSelected) { return $true } } } catch { }
  try { $cls = [string]$el.Current.ClassName; if ($cls) { $toks = $cls -split '\s+'; if (($toks -contains 'is-active') -or ($toks -contains 'mdc-list-item--activated')) { return $true } } } catch { }
  return $false }
function Test-DocTitle($winEl, [string]$want) {
  if (-not $want) { return $false }
  try { $wn = Norm $winEl.Current.Name; if ($wn -eq $want -or ($want.Length -ge 4 -and $wn.StartsWith($want + ' - '))) { return $true } } catch { }
  try {
    $cond = New-Object System.Windows.Automation.PropertyCondition([System.Windows.Automation.AutomationElement]::ControlTypeProperty, [System.Windows.Automation.ControlType]::Document)
    foreach ($doc in $winEl.FindAll([System.Windows.Automation.TreeScope]::Descendants, $cond)) {
      try {
        $dn = (Norm $doc.Current.Name) -replace '\s*-\s*(google\s+)?gemini$', ''
        if (-not $dn) { continue }
        if ($dn -eq $want) { return $true }
        if ($want.Length -ge 4 -and ($dn.StartsWith($want + ' - ') -or $dn.StartsWith($want + ' | '))) { return $true } } catch { } } } catch { }
  return $false }
function Switch-Chat($winEl, [string]$title) {
  $want = Norm $title
  if (-not $want) { return $false }
  if (Test-DocTitle $winEl $want) { return $true }
  $found = @(Find-Chat $winEl $title)
  if ($found.Count -ne 1) { return $false }
  $el = $found[0]
  if (Test-Selected $el) { return $true }
  $acted = $false
  try { $sp = $null; if ($el.TryGetCurrentPattern([System.Windows.Automation.SelectionItemPattern]::Pattern, [ref]$sp)) { $sp.Select(); $acted = $true } } catch { }
  if (-not $acted) { try { $ip = $null; if ($el.TryGetCurrentPattern([System.Windows.Automation.InvokePattern]::Pattern, [ref]$ip)) { $ip.Invoke(); $acted = $true } } catch { } }
  if (-not $acted) { return $false }
  $deadline = [DateTime]::UtcNow.AddMilliseconds(2000)
  while ([DateTime]::UtcNow -lt $deadline) {
    if ((Test-Selected $el) -or (Test-DocTitle $winEl $want)) { return $true }
    Start-Sleep -Milliseconds 150 }
  return $false }
function Test-Inside($inner, $outer) { if ($null -eq $inner -or $null -eq $outer) { return $false }; if ($inner.Width -le 0 -or $inner.Height -le 0) { return $false }; return ($inner.Left -ge ($outer.Left - 2) -and $inner.Top -ge ($outer.Top - 2) -and $inner.Right -le ($outer.Right + 2) -and $inner.Bottom -le ($outer.Bottom + 2)) }
function Test-Focus($inputEl, [int]$procId) { try { $fe = [System.Windows.Automation.AutomationElement]::FocusedElement; return ($fe -and ([int]$fe.Current.ProcessId -eq $procId) -and (Test-Inside $fe.Current.BoundingRectangle $inputEl.Current.BoundingRectangle)) } catch { return $false } }
function Restore-Clip($orig, [uint32]$sAfter, [string]$secret) {
  try {
    if ([UiaWin32]::GetClipboardSequenceNumber() -eq $sAfter) {
      if (-not $orig) { [System.Windows.Forms.Clipboard]::Clear(); return }
      [System.Windows.Forms.Clipboard]::SetDataObject($orig, $true); return }
    $cur = ''
    try { if ([System.Windows.Forms.Clipboard]::ContainsText()) { $cur = [string][System.Windows.Forms.Clipboard]::GetText() } } catch { $cur = '' }
    if ($secret -and (Norm-Text $cur) -eq (Norm-Text $secret)) {
      if (-not $orig) { [System.Windows.Forms.Clipboard]::Clear() } else { [System.Windows.Forms.Clipboard]::SetDataObject($orig, $true) } } } catch { } }
function Wait-Cleared($inputEl, [int]$ms) {
  $deadline = [DateTime]::UtcNow.AddMilliseconds($ms)
  while ([DateTime]::UtcNow -lt $deadline) {
    if ((Read-Input $inputEl).Trim().Length -eq 0) { return $true }
    Start-Sleep -Milliseconds 150 }
  return $false }
function Wait-Pasted($inputEl, [string]$text, [uint32]$sAfter, [int]$ms) {
  $want = Norm-Text $text
  $deadline = [DateTime]::UtcNow.AddMilliseconds($ms)
  while ([DateTime]::UtcNow -lt $deadline) {
    if ((Norm-Text (Read-Input $inputEl)) -eq $want) { return ([UiaWin32]::GetClipboardSequenceNumber() -eq $sAfter) }
    Start-Sleep -Milliseconds 100 }
  return $false }
function Resolve-Window($p) {
  $r = @{ ok = $false; code = 'window_unavailable'; pid = 0; a11y = $false; win = $null; hwnd = [IntPtr]::Zero; input = $null; count = 0 }
  $res = Get-MainPid $p
  if (-not $res.ok) { $r.code = $res.code; return $r }
  $r.pid = [int]$res.pid
  $r.a11y = [bool]$res.a11y
  $wins = Get-Windows $r.pid
  $r.count = $wins.Count
  if ($wins.Count -eq 0) { return $r }
  $pairs = @()
  foreach ($w in $wins) { $inp = Find-Input $w.El; if ($inp) { $pairs += [pscustomobject]@{ W = $w; Inp = $inp } } }
  if ($pairs.Count -eq 1) { $r.ok = $true; $r.win = $pairs[0].W.El; $r.hwnd = [IntPtr]$pairs[0].W.Hwnd; $r.input = $pairs[0].Inp; return $r }
  if ($pairs.Count -gt 1) { $r.code = 'window_ambiguous'; return $r }
  if ($wins.Count -eq 1) {
    $r.win = $wins[0].El
    $r.hwnd = [IntPtr]$wins[0].Hwnd
    if ($r.a11y) { $r.code = 'input_missing' } else { $r.code = 'a11y_flag_missing' }
    return $r }
  $r.code = 'window_ambiguous'
  return $r }
function Invoke-Deliver($p) {
  $text = ''
  try { if ($p -and $p.text) { $text = [string]$p.text } } catch { $text = '' }
  if (-not $text.Trim()) { return (Fail-Obj 'deliver_failed' 'empty_text' $false) }
  $rw = Resolve-Window $p
  if (-not $rw.ok) { return (Fail-Obj $rw.code ('resolve_' + $rw.code) ($rw.code -in @('window_unavailable', 'input_missing'))) }
  $winEl = $rw.win
  $inputEl = $rw.input
  $hwnd = [IntPtr]$rw.hwnd
  $title = ''
  try { if ($p -and $p.chatTitle) { $title = [string]$p.chatTitle } } catch { $title = '' }
  if ($title.Trim()) {
    $switched = Switch-Chat $winEl $title
    $fb = ($p -and $p.fallbackToCurrentChat -eq $true)
    if ($switched) {
      $rw2 = Resolve-Window $p
      if (-not $rw2.ok) { return (Fail-Obj $rw2.code ('post_switch_' + $rw2.code) $true) }
      $winEl = $rw2.win; $inputEl = $rw2.input; $hwnd = [IntPtr]$rw2.hwnd
    } elseif (-not $fb) {
      return (Fail-Obj 'chat_not_found' ('title=' + $title.Substring(0, [Math]::Min(40, $title.Length))) $false) } }
  if (-not $inputEl) { return (Fail-Obj 'input_missing' 'edit_control_not_found' $true) }
  $waitIdle = -not ($p -and $p.waitIdle -eq $false)
  $idleMs = 180000
  try { if ($p -and $p.waitIdleTimeoutMs) { $idleMs = [int]$p.waitIdleTimeoutMs } } catch { $idleMs = 180000 }
  $idleMs = [Math]::Min(600000, [Math]::Max(1000, $idleMs))
  if ($waitIdle) {
    $deadline = [DateTime]::UtcNow.AddMilliseconds($idleMs)
    while (Test-Busy (Get-Buttons $winEl)) {
      if ([DateTime]::UtcNow -gt $deadline) { return (Fail-Obj 'busy_timeout' 'generation_still_running' $true) }
      Start-Sleep -Milliseconds 400 } }
  if ((Read-Input $inputEl).Trim().Length -gt 0) { return (Fail-Obj 'input_draft_present' 'composer_not_empty' $false) }
  $vp = Get-VP $inputEl
  $pureErr = 'no_value_pattern'
  $sendAttempted = $false
  if ($vp) {
    try {
      $vp.SetValue($text)
      Start-Sleep -Milliseconds 150
      if ((Read-Input $inputEl).Trim() -eq $text.Trim()) {
        $sb = Find-Send (Get-Buttons $winEl) $inputEl
        $ip = $null
        if ($sb -and $sb.El.TryGetCurrentPattern([System.Windows.Automation.InvokePattern]::Pattern, [ref]$ip)) {
          $ip.Invoke(); $sendAttempted = $true
          if (Wait-Cleared $inputEl 2500) { return (Ok-Obj 'uia_silent' $false) }
          $pureErr = 'send_not_confirmed'
        } else { $pureErr = 'no_explicit_send' }
      } else { $pureErr = 'value_not_stuck' }
    } catch { $pureErr = 'uia_write_exception' } }
  if ($sendAttempted) { return (Fail-Obj 'send_unconfirmed' 'invoke_not_confirmed' $true) }
  if ((Read-Input $inputEl).Trim().Length -gt 0) {
    try { if ($vp) { $vp.SetValue('') } } catch { }
    Start-Sleep -Milliseconds 150
    if ((Read-Input $inputEl).Trim().Length -gt 0) { return (Fail-Obj 'deliver_failed' 'residual_not_cleared' $false) } }
  if ($p -and $p.strictBackground -eq $true) { return (Fail-Obj 'deliver_failed' ('strict_background:' + $pureErr) $false) }
  $orig = $null
  try { $orig = [System.Windows.Forms.Clipboard]::GetDataObject() } catch { $orig = $null }
  if ($orig) {
    foreach ($fmt in @('FileDrop', 'FileNameW', 'Bitmap', 'DeviceIndependentBitmap', 'EnhancedMetafile', 'WaveAudio')) {
      try { if ($orig.GetDataPresent($fmt)) { return (Fail-Obj 'clipboard_non_text' ('format=' + $fmt) $false) } } catch { } } }
  $sAfter = [uint32]0
  try {
    $data = New-Object System.Windows.Forms.DataObject
    $data.SetText($text)
    try { $data.SetData('CanIncludeInClipboardHistory', [System.IO.MemoryStream]::new([byte[]](0, 0, 0, 0))) } catch { [Console]::Error.WriteLine('clipboard history flag unsupported') }
    try { $data.SetData('CanUploadToCloudClipboard', [System.IO.MemoryStream]::new([byte[]](0, 0, 0, 0))) } catch { [Console]::Error.WriteLine('clipboard cloud flag unsupported') }
    [System.Windows.Forms.Clipboard]::SetDataObject($data, $true)
    $sAfter = [UiaWin32]::GetClipboardSequenceNumber()
  } catch { return (Fail-Obj 'deliver_failed' 'clipboard_write_failed' $true) }
  try {
    if ([UiaWin32]::IsIconic($hwnd)) { [void][UiaWin32]::ShowWindow($hwnd, 9); Start-Sleep -Milliseconds 180 }
    [UiaWin32]::keybd_event(0x12, 0, 0, [UIntPtr]::Zero)
    [void][UiaWin32]::SetForegroundWindow($hwnd)
    [UiaWin32]::keybd_event(0x12, 0, 2, [UIntPtr]::Zero)
    Start-Sleep -Milliseconds 200
    try { $inputEl.SetFocus(); Start-Sleep -Milliseconds 80 } catch { }
    if ([UiaWin32]::GetForegroundWindow() -ne $hwnd -or -not (Test-Focus $inputEl ([int]$rw.pid))) { return (Fail-Obj 'focus_verify_failed' 'fg_or_focus_lost' $true) }
    if ([UiaWin32]::GetClipboardSequenceNumber() -ne $sAfter) { [Console]::Error.WriteLine('clipboard changed before paste'); return (Fail-Obj 'deliver_failed' 'clipboard_changed_pre_paste' $true) }
    [UiaWin32]::keybd_event(0x11, 0, 0, [UIntPtr]::Zero)
    [UiaWin32]::keybd_event(0x56, 0, 0, [UIntPtr]::Zero)
    [UiaWin32]::keybd_event(0x56, 0, 2, [UIntPtr]::Zero)
    [UiaWin32]::keybd_event(0x11, 0, 2, [UIntPtr]::Zero)
    if (-not (Wait-Pasted $inputEl $text $sAfter 1500)) { [Console]::Error.WriteLine('paste content or seq mismatch'); return (Fail-Obj 'send_unconfirmed' 'paste_not_confirmed' $true) }
    if ([UiaWin32]::GetForegroundWindow() -ne $hwnd -or -not (Test-Focus $inputEl ([int]$rw.pid))) { return (Fail-Obj 'focus_verify_failed' 'fg_or_focus_lost_before_send' $true) }
    $sb2 = Find-Send (Get-Buttons $winEl) $inputEl
    $ip2 = $null
    $invoked = $false
    if ($sb2 -and $sb2.El.TryGetCurrentPattern([System.Windows.Automation.InvokePattern]::Pattern, [ref]$ip2)) { $ip2.Invoke(); $invoked = $true }
    if (-not $invoked) {
      # P1-2：走 Enter 前再核一次前台+焦点，不在目标输入框就绝不按键
      if ([UiaWin32]::GetForegroundWindow() -ne $hwnd -or -not (Test-Focus $inputEl ([int]$rw.pid))) { return (Fail-Obj 'focus_verify_failed' 'fg_or_focus_lost_before_enter' $true) }
      [UiaWin32]::keybd_event(0x0D, 0, 0, [UIntPtr]::Zero); [UiaWin32]::keybd_event(0x0D, 0, 2, [UIntPtr]::Zero) }
    if (Wait-Cleared $inputEl 3000) { return (Ok-Obj 'fallback_paste' $true) }
    return (Fail-Obj 'send_unconfirmed' 'send_not_confirmed' $true) } finally {
    Restore-Clip $orig $sAfter $text } }
function Invoke-Probe($p) {
  $o = @{ ok = $false; mainPid = 0; a11yEnabled = $false; mainWindowFound = $false; windowCount = 0; hasEdit = $false; isBusy = $false; inputHasDraft = $false; chatTitleFound = $false; errorCode = $null }
  $rw = Resolve-Window $p
  $o.mainPid = [int]$rw.pid
  $o.a11yEnabled = [bool]$rw.a11y
  $o.windowCount = [int]$rw.count
  if ($rw.count -gt 0) { $o.mainWindowFound = $true }
  if (-not $rw.ok) { $o.errorCode = $rw.code; return $o }
  $o.hasEdit = $true
  $o.inputHasDraft = ((Read-Input $rw.input).Trim().Length -gt 0)
  $o.isBusy = Test-Busy (Get-Buttons $rw.win)
  $o.chatTitleFound = $true
  $diag = ''
  try {
    if ($p -and $p.chatTitle) {
      $want = Norm ([string]$p.chatTitle)
      $byDoc = Test-DocTitle $rw.win $want
      $side = @(Find-Chat $rw.win ([string]$p.chatTitle)).Count
      $o.chatTitleFound = ($byDoc -or ($side -eq 1))
      if (-not $o.chatTitleFound) { $diag = "doc=$byDoc sidebar=$side" } }
  } catch { $o.chatTitleFound = $false; $diag = 'title_check_error' }
  if (-not $o.chatTitleFound) { $o.errorCode = 'chat_not_found'; if ($diag) { $o.diag = $diag } } else { $o.ok = $true }
  return $o }
try {
  while ($true) {
    $line = $script:In.ReadLine()
    if ($null -eq $line) { break }
    $line = $line.Trim()
    if (-not $line) { continue }
    $req = $null
    try { $req = ConvertFrom-Json -InputObject $line } catch { Out-Json @{ id = ''; ok = $false; code = 'deliver_failed'; detail = 'bad_json'; retryable = $false }; continue }
    $id = ''
    $op = ''
    $payload = $null
    try { $id = [string]$req.id } catch { $id = '' }
    try { $op = [string]$req.op } catch { $op = '' }
    try { $payload = $req.payload } catch { $payload = $null }
    try {
      if ($op -eq 'ping') { Out-Json @{ id = $id; ok = $true; pong = $true; psVersion = $PSVersionTable.PSVersion.ToString(); sta = [string][System.Threading.Thread]::CurrentThread.GetApartmentState() }; continue }
      if ($op -eq 'probe') { Out-Json @{ id = $id; ok = $true; probe = (Invoke-Probe $payload) }; continue }
      if ($op -eq 'deliver') { $r = Invoke-Deliver $payload; $h = @{ id = $id }; foreach ($k in $r.Keys) { $h[$k] = $r[$k] }; Out-Json $h; continue }
      Out-Json @{ id = $id; ok = $false; code = 'deliver_failed'; detail = 'unknown_op'; retryable = $false }
    } catch { Out-Json @{ id = $id; ok = $false; code = 'deliver_failed'; detail = [string]$_.Exception.GetType().Name; retryable = $true } } } } finally {
  try { $script:Out.Flush() } catch { }
  try { $script:In.Dispose() } catch { }
  try { $script:Out.Dispose() } catch { } }
exit 0
