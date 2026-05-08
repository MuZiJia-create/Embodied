@echo off
setlocal

set PROJECT_DIR=%~dp0
set PYTHON=D:\Users\holmesi\anaconda3\envs\embodied\python.exe

set http_proxy=
set https_proxy=
set HTTP_PROXY=
set HTTPS_PROXY=
set all_proxy=
set ALL_PROXY=

cd /d "%PROJECT_DIR%"
"%PYTHON%" -m uvicorn serve0818:app --host 0.0.0.0 --port 7000 --reload
