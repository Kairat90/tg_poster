@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"

echo ============================================
echo   BUILD tg_poster.exe  (DESKTOP WINDOW)
echo   Entry: desktop_main.py
echo   npm run build does NOT update the exe!
echo ============================================
echo.

if not exist "%~dp0venv\Scripts\python.exe" (
    echo [ERROR] venv\Scripts\python.exe not found
    pause
    exit /b 1
)

echo [1/3] pip install...
"%~dp0venv\Scripts\python.exe" -m pip install -q -r "%~dp0requirements.txt" pyinstaller
if errorlevel 1 (
    pause
    exit /b 1
)

echo [2/3] PyInstaller desktop_main.py ...
if exist "%~dp0dist\tg_poster.exe" del /f /q "%~dp0dist\tg_poster.exe"
if exist "%~dp0tg_poster.exe" del /f /q "%~dp0tg_poster.exe"

"%~dp0venv\Scripts\python.exe" -m PyInstaller ^
    --noconfirm ^
    --clean ^
    --onefile ^
    --windowed ^
    --name tg_poster ^
    --collect-all customtkinter ^
    --hidden-import desktop_main ^
    --hidden-import ui ^
    --hidden-import telegram_service ^
    --hidden-import repository ^
    --hidden-import config ^
    --hidden-import logger_config ^
    --hidden-import qrcode ^
    --collect-submodules qrcode ^
    "%~dp0desktop_main.py"
if errorlevel 1 (
    echo [ERROR] PyInstaller failed
    pause
    exit /b 1
)

echo [3/3] Copy to project root...
copy /Y "%~dp0dist\tg_poster.exe" "%~dp0tg_poster.exe"
if errorlevel 1 (
    echo [ERROR] copy failed
    pause
    exit /b 1
)

echo.
echo OK: %~dp0tg_poster.exe
for %%I in ("%~dp0tg_poster.exe") do echo Size: %%~zI bytes  Time: %%~tI
echo.
echo Close start_worker.bat and the site before starting this exe.
echo One my_account.session cannot be used by exe and worker together.
echo.
pause
