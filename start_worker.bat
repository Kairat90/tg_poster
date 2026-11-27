@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"

echo === TG Poster: worker ===
echo.
echo Vazhno: ne zapuskayte worker vmeste s tg_poster.exe
echo         i ne zapuskayte vtoroy worker — odin my_account.session.
echo.

if not exist "%~dp0venv\Scripts\python.exe" (
  echo [ERROR] Ne nayden venv\Scripts\python.exe
  pause
  exit /b 1
)

echo Zapusk worker (Telegram + raspisanie)...
echo Okno ne zakryvayte, poka nuzhen avtoposting.
echo.
"%~dp0venv\Scripts\python.exe" "%~dp0worker_main.py"
set EXITCODE=%ERRORLEVEL%
echo.
if not "%EXITCODE%"=="0" (
  echo [ERROR] Worker zavershilsya s kodom %EXITCODE%.
) else (
  echo Worker ostanovlen.
)
pause
exit /b %EXITCODE%
