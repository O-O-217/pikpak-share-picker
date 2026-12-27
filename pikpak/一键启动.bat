@echo off
setlocal
chcp 65001 >nul
call "%~dp0启动工作台.bat" --background --tunnel --resume-downloader
exit /b %errorlevel%
