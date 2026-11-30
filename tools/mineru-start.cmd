@echo off
rem ============================================================
rem  MinerU local parsing - one-click launcher
rem  Double-click: starts mineru-api on 8000 (cold start can take
rem  minutes on GPU), then the protocol bridge on 8010, then waits
rem  for both health checks. Keep both new windows open.
rem  ASCII-only on purpose: a .cmd with non-ASCII text breaks when
rem  cmd.exe reads it under another code page. Chinese docs: tools\README.md
rem ============================================================
setlocal EnableExtensions
set "BASE=%~dp0"
set "VENV=D:\mineru-env"

if /i "%~1"=="--api" goto :runApi
if /i "%~1"=="--bridge" goto :runBridge

echo === MinerU local parsing / startup check ===
echo.

call :portUp 8000
if not errorlevel 1 (
  echo [skip] port 8000 already has the parse service
) else (
  if not exist "%VENV%\Scripts\mineru-api.exe" (
    echo [ERROR] not found: "%VENV%\Scripts\mineru-api.exe"
    echo         fix the VENV variable at the top of this file
  ) else (
    echo [start] mineru-api on :8000  - cold start can take a few minutes
    start "MinerU parse service :8000" "%BASE%mineru-start.cmd" --api
  )
)

call :portUp 8010
if not errorlevel 1 (
  echo [skip] port 8010 already has the bridge
) else (
  echo [start] protocol bridge on :8010
  start "MinerU bridge :8010" "%BASE%mineru-bridge.cmd"
)

echo.
echo === health check ===
call :waitHealth 8000 "parse service" 60
call :waitHealth 8010 "bridge       " 12
echo.
echo Two OK lines above == you can import PDFs in DSH now.
echo If 8000 FAILs: check the GPU/model log in its window.
echo If 8010 FAILs: another program is probably using port 8010.
echo Close both windows when you are done; run this file again next time.
echo.
echo (this window closes itself in about 60 seconds)
ping -n 61 127.0.0.1 >nul
exit /b 0

rem ============================================================
:runApi
set "VIRTUAL_ENV=%VENV%"
set "PATH=%VENV%\Scripts;%PATH%"
cd /d "%USERPROFILE%"
"%VENV%\Scripts\mineru-api.exe" --host 127.0.0.1 --port 8000
echo.
echo [mineru-api exited] press any key to close
pause >nul
exit /b 0

:runBridge
exit /b 0

rem ============================================================
:portUp
rem %1 = port; exit 0 when already listening
powershell -NoProfile -Command "if (Get-NetTCPConnection -LocalPort %1 -State Listen -ErrorAction SilentlyContinue) { exit 0 } else { exit 1 }"
exit /b %errorlevel%

:waitHealth
rem %1 = port, %2 = label, %3 = max checks (about 5s each)
set "P=%~1"
set "N=%~2"
set "MAX=%~3"
if "%MAX%"=="" set "MAX=12"
set "I=0"
:waitLoop
powershell -NoProfile -Command "try { $r = Invoke-RestMethod 'http://127.0.0.1:%P%/v1/health' -TimeoutSec 2; Write-Output ('[OK]   ' + '%N%' + ' :%P% -> ' + $r.version) } catch { exit 1 }" && exit /b 0
set /a I+=1
if %I% GEQ %MAX% goto waitFail
set /a M=I%%5
if %M%==0 echo   ... %N% :%P% still starting, waiting
ping -n 6 127.0.0.1 >nul
goto waitLoop
:waitFail
echo [FAIL] %N% :%P% not ready after %MAX% checks
exit /b 1
