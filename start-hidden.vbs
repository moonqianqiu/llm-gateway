' Start llm-gateway with a hidden console window.
' Put a shortcut to this file in shell:startup for logon autostart,
' or run it directly. The gateway writes gateway.log itself (see logFile /
' logMaxLines in config.json; the file keeps only the most recent lines).
' Stop it from http://127.0.0.1:18888/__control/ or with stop.bat.
Set fso = CreateObject("Scripting.FileSystemObject")
Set sh = CreateObject("WScript.Shell")
sh.CurrentDirectory = fso.GetParentFolderName(WScript.ScriptFullName)
sh.Run "cmd /c llm-gateway.exe -config config.json", 0, False
