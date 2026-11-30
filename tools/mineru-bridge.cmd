@echo off
rem MinerU protocol bridge launcher (ASCII-only on purpose; see tools\README.md).
rem Appends the bridge log to tools\mineru-bridge.log. Delete the log any time.
cd /d "%~dp0.."
"D:\software\nodejs\node.exe" tools\mineru-bridge.mjs >> "tools\mineru-bridge.log" 2>&1
echo.
echo [mineru-bridge exited] press any key to close
pause >nul
