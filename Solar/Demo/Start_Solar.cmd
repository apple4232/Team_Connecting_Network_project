@echo off
cd /d "%~dp0"
python solar_app.py
if errorlevel 1 pause
