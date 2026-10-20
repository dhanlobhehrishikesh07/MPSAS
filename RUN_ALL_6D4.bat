@echo off
:: ============================================================
::  6D-4 automatic run: all five checks in one go.
::  Put this file, auto_6d4.py and auto_6d4_gui.py in final_project
::  (next to main.py and your key files), then double-click.
:: ============================================================
cd /d "%~dp0"
echo.
echo  6D-4 AUTOMATIC RUN   (about 15-25 minutes, do not touch the mouse or keyboard)
echo  Close the app and any initiator window first.
echo.
set /p PROJ=Full path of a project folder that syncs (example D:\MyProject): 
if not exist "%PROJ%" (
    echo Folder not found.
    pause
    exit /b 1
)
set PY=python
where python >nul 2>&1 || set PY=py
%PY% auto_6d4.py "%PROJ%" --size-gb 3
echo.
echo  Finished. Send back the file AUTO_6D4_RESULTS_*.zip from this folder.
pause
