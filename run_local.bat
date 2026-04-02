@echo off
setlocal

set PROJECT_DIR=%~dp0
set PYTHON=D:\Users\holmesi\anaconda3\envs\embodied\python.exe

cd /d "%PROJECT_DIR%"
"%PYTHON%" -m uvicorn serve0818:app --host 0.0.0.0 --port 7000 --reload
