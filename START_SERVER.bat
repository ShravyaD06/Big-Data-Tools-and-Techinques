@echo off
title Job Market Data Warehouse Application
echo ======================================================================
echo    STARTING JOB MARKET DATA WAREHOUSE APPLICATION (PORT 8080)...
echo ======================================================================
echo.
echo Launching http://localhost:8080 in your browser...
start http://localhost:8080
echo.
echo Server active on port 8080.
echo Press Ctrl+C to stop the server when done.
echo.
python "%~dp0server.py" 8080
pause
