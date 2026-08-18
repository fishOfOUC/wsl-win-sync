@echo off
REM ============================================================
REM  wsl-win-sync v2 - Windows 端去中心化启动脚本
REM  用法: start-windows.bat <同步目录> [基准端口] [bootstrap ip:port]
REM  示例: start-windows.bat D:\project
REM        start-windows.bat D:\project 9000
REM ============================================================

setlocal
set ROOT=%~1
set BASE_PORT=%~2
set BOOTSTRAP=%~3

if "%ROOT%"=="" (
    echo 用法: start-windows.bat ^<同步目录^> [基准端口] [bootstrap ip:port]
    echo 示例: start-windows.bat D:\project
    exit /b 1
)

if "%BASE_PORT%"=="" set BASE_PORT=9000

echo 启动 wsl-win-sync v2 (去中心化)
echo   目录    : %ROOT%
echo   基准端口: %BASE_PORT%

if not "%BOOTSTRAP%"=="" (
    echo   Bootstrap: %BOOTSTRAP%
    python "%~dp0sync.py" "%ROOT%" --base-port %BASE_PORT% --bootstrap %BOOTSTRAP%
) else (
    python "%~dp0sync.py" "%ROOT%" --base-port %BASE_PORT%
)

endlocal
