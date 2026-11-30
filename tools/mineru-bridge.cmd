@echo off
rem MinerU 协议桥启动器（供开机自启的 vbs 静默调用，也可手动双击）
rem 日志追加到 tools\mineru-bridge.log，不需要时删掉该文件即可
cd /d "%~dp0.."
"D:\software\nodejs\node.exe" tools\mineru-bridge.mjs >> "tools\mineru-bridge.log" 2>&1
