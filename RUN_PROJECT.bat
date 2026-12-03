@echo off
title Job Market Data Warehouse Runner
echo ======================================================================
echo    BIG DATA & TECHNIQUES: JOB MARKET DATA WAREHOUSING RUNNER
echo ======================================================================
echo.
python "%~dp0scripts\run_pipeline.py"
echo.
echo Launching Interactive Dashboard in your default browser...
start "" "%~dp0dashboard.html"
echo.
echo [DONE] The warehouse pipeline has completed and the dashboard is open!
pause
