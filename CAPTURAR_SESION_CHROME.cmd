@echo off
cd /d "%~dp0"
py -3 capturar_sesion_chrome.py
if errorlevel 1 pause
