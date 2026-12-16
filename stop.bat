@echo off
chcp 65001 >nul
rem Fallback stop: the hidden instance cannot receive Ctrl+C.
rem Prefer the button at http://127.0.0.1:18888/__control/ (graceful shutdown).
taskkill /F /IM llm-gateway.exe >nul 2>&1
if errorlevel 1 (
  echo 网关未在运行。
) else (
  echo 已停止 llm-gateway。
)
pause
