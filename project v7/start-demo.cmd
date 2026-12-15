@echo off
setlocal
set "SCRIPT=%~dp0app\recovery_demo_gui.py"
if /I "%~1"=="compare" set "SCRIPT=%~dp0run_live.py"
if /I "%~1"=="transfer" set "SCRIPT=%~dp0app\lan_transfer_gui.py"
if not exist "%SCRIPT%" (
    echo Program file missing: "%SCRIPT%"
    exit /b 1
)
pushd "%~dp0" || exit /b 1
set "LOCAL_PYTHON="
for %%V in (39 310 311 312 313 314) do if exist "%LOCALAPPDATA%\Programs\Python\Python%%V\python.exe" set "LOCAL_PYTHON=%LOCALAPPDATA%\Programs\Python\Python%%V\python.exe"
if defined LOCAL_PYTHON goto local_python
where python.exe >nul 2>nul
if errorlevel 1 goto check_launcher
python.exe -B -c "import sys; raise SystemExit(sys.version_info < (3, 9))" >nul 2>nul
if not errorlevel 1 goto path_python
:check_launcher
where py.exe >nul 2>nul
if errorlevel 1 goto python_missing
py.exe -3 -B -c "import sys; raise SystemExit(sys.version_info < (3, 9))" >nul 2>nul
if not errorlevel 1 goto python_launcher
:python_missing
echo Python 3.9+ was not found. Install Python with Tcl/Tk or run the script with your installed Python.
popd
pause
exit /b 1

:local_python
"%LOCAL_PYTHON%" -B "%SCRIPT%"
goto done

:path_python
python.exe -B "%SCRIPT%"
goto done

:python_launcher
py.exe -3 -B "%SCRIPT%"

:done
set "RESULT=%ERRORLEVEL%"
popd
if /I "%~1"=="compare" pause
if not "%RESULT%"=="0" if /I not "%~1"=="compare" pause
exit /b %RESULT%
