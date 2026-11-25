@echo off
if "%~1"=="" (
 echo Usage: collect-sync.cmd "C:\path\to\Node-RED-userDir"
 exit /b 2
)
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0collect-sync.ps1" -UserDir "%~1"
