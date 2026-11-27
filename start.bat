@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"

echo === TG Poster: web ===
echo.
echo Vazhno: ne zapuskayte odnovremenno start.bat i tg_poster.exe
echo         (i ne dva worker) — odin fayl my_account.session.
echo.

if not exist "%~dp0venv\Scripts\python.exe" (
  echo [ERROR] Ne nayden venv\Scripts\python.exe
  echo Sozdayte okruzhenie i ustanovite zavisimosti iz README.
  pause
  exit /b 1
)

if exist "%~dp0frontend\package.json" (
  echo Sborka frontend...
  pushd "%~dp0frontend"
  call npm run build
  if errorlevel 1 (
    echo [ERROR] Frontend build failed.
    popd
    pause
    exit /b 1
  )
  popd
  echo.
)

echo Zapusk web: http://127.0.0.1:8000/app
echo Dlya Telegram otdelno zapustite start_worker.bat
echo Okno ne zakryvayte, poka polzuetes prilozheniem.
echo.
"%~dp0venv\Scripts\python.exe" "%~dp0main.py"
set EXITCODE=%ERRORLEVEL%
echo.
if not "%EXITCODE%"=="0" (
  echo [ERROR] Web zavershilsya s kodom %EXITCODE%.
) else (
  echo Web ostanovlen.
)
pause
exit /b %EXITCODE%
