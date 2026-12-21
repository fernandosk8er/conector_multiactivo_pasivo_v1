@echo off
cd /d "%~dp0"
py -3 receptor_multi_activo.py
if errorlevel 1 pause
