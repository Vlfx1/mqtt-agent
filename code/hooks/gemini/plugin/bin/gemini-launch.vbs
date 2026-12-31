' Batch 57 T2: no-console companion launcher (invoked by the patched .lnk).
' Usage: wscript.exe //B //Nologo gemini-launch.vbs "<node.exe>" "<gemini-wake.mjs>" [flags...]
' Red line: no hardcoded paths; message bodies and tokens never pass through this script.
Option Explicit
Dim sh, cmd, i
If WScript.Arguments.Count < 2 Then
  WScript.Quit 87
End If
Set sh = CreateObject("WScript.Shell")
cmd = QuoteArg(WScript.Arguments(0)) & " " & QuoteArg(WScript.Arguments(1)) & " launch"
For i = 2 To WScript.Arguments.Count - 1
  cmd = cmd & " " & QuoteArg(WScript.Arguments(i))
Next
sh.Run cmd, 0, False
Set sh = Nothing

Function QuoteArg(value)
  Dim s, out, i, ch, bl
  s = CStr(value)
  s = Replace(s, Chr(13), " ")
  s = Replace(s, Chr(10), " ")
  s = Replace(s, Chr(0), "")
  out = ""
  bl = 0
  For i = 1 To Len(s)
    ch = Mid(s, i, 1)
    If ch = Chr(92) Then
      bl = bl + 1
    ElseIf ch = Chr(34) Then
      out = out & String(bl * 2 + 1, Chr(92)) & Chr(34)
      bl = 0
    Else
      If bl > 0 Then
        out = out & String(bl, Chr(92))
        bl = 0
      End If
      out = out & ch
    End If
  Next
  If bl > 0 Then out = out & String(bl * 2, Chr(92))
  QuoteArg = Chr(34) & out & Chr(34)
End Function
