@echo off
setlocal
chcp 65001 >nul
pushd "%~dp0.." || exit /b 1

if not exist "pikpak\picker\__main__.py" (
  echo [错误] 未找到 pikpak\picker\__main__.py。
  echo 请保持解压后的 pikpak\ 目录结构完整，不要单独移动本脚本或重命名 pikpak 文件夹。
  set "result=1"
  pause
  goto finish
)

if /I "%~1"=="--background" goto background
if not "%~1"=="" goto passthrough

:menu
echo.
echo   PikPak 工作台
echo   ----------------------------------
echo   [1] 电脑网页工作台（默认，直接回车）
echo   [2] 手机局域网扫码（同一 Wi-Fi）
echo   [3] 手机外网隧道扫码（自动复用常驻隧道）
echo   [4] 重启网页后端（有隧道则保留不断线）
echo   [5] 后台启动下载器（无黑窗）
echo   [6] 停止常驻隧道
echo   [7] 重置手机扫码令牌
echo   [8] 停止后台网页后端
echo   [0] 退出
echo.
set "choice=1"
set /p "choice=请输入编号 [1]: "

if "%choice%"=="1" goto pc
if "%choice%"=="2" goto lan
if "%choice%"=="3" goto tunnel
if "%choice%"=="4" goto restart
if "%choice%"=="5" goto resume
if "%choice%"=="6" goto stop_tunnel
if "%choice%"=="7" goto rotate_token
if "%choice%"=="8" goto stop_picker
if "%choice%"=="0" goto quit
echo 无效输入，请重新选择。
goto menu

:check_env
set "PY_CMD="
set "PY_EXE="
python -c "import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)" >nul 2>&1 && set "PY_CMD=python"
if not defined PY_CMD py -3 -c "import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)" >nul 2>&1 && set "PY_CMD=py -3"
if not defined PY_CMD (
  echo [错误] 未检测到可用的 Python 3.11 或更高版本。
  echo 请前往 https://www.python.org/downloads/ 安装 Python 3.11+（安装时勾选 Add python.exe to PATH）。
  exit /b 1
)
for /f "usebackq delims=" %%E in (`%PY_CMD% -c "import sys; print(sys.executable)" 2^>nul`) do set "PY_EXE=%%E"
if not defined PY_EXE set "PY_EXE=python"
%PY_CMD% -c "import requests" >nul 2>&1
if not errorlevel 1 exit /b 0
set "install_dep=Y"
set /p "install_dep=缺少依赖 requests，是否自动安装？[Y/n] "
if /I not "%install_dep%"=="Y" (
  echo [提示] 已取消自动安装。请在当前目录运行以下命令安装依赖：
  echo   %PY_CMD% -m pip install -r pikpak/requirements.txt
  exit /b 1
)
echo 正在安装依赖 requests...
%PY_CMD% -m pip install -r pikpak/requirements.txt
if errorlevel 1 (
  echo 默认源安装失败，尝试使用清华 PyPI 镜像源重试...
  %PY_CMD% -m pip install -i https://pypi.tuna.tsinghua.edu.cn/simple -r pikpak/requirements.txt
)
%PY_CMD% -c "import requests" >nul 2>&1
if errorlevel 1 (
  echo [错误] 自动安装依赖库 requests 失败。
  echo 请在当前目录手动运行以下命令安装依赖：
  echo   %PY_CMD% -m pip install -i https://pypi.tuna.tsinghua.edu.cn/simple -r pikpak/requirements.txt
  exit /b 1
)
exit /b 0

:background
call :check_env || goto fail_pause
set "BG_ARGS="
:bg_collect
shift
if "%~1"=="" goto bg_run
set "BG_ARGS=%BG_ARGS% %1"
goto bg_collect
:bg_run
powershell -NoProfile -Command "$a = @('-B','-m','pikpak.picker'); if ($env:BG_ARGS) { $a += ($env:BG_ARGS.Trim() -split '\s+' | Where-Object { $_ }) }; try { Start-Process -FilePath $env:PY_EXE -ArgumentList $a -WorkingDirectory (Get-Location).Path -WindowStyle Hidden -ErrorAction Stop } catch { Write-Error $_.Exception.Message; exit 1 }"
set "result=%errorlevel%"
if not "%result%"=="0" (
  echo [错误] 后台启动网页工作台失败（退出码 %result%）。
  pause
  goto finish
)
goto finish

:stop_picker
set "result=0"
if exist "pikpak\runtime\picker\server.pid" (
  for /f "usebackq tokens=1" %%P in ("pikpak\runtime\picker\server.pid") do (
    echo %%P| findstr /R "^[0-9][0-9]*$" >nul && (
      tasklist /FI "PID eq %%P" /FI "IMAGENAME eq python*" /FO CSV /NH 2>nul | findstr /I "python" >nul && (
        taskkill /FI "PID eq %%P" /FI "IMAGENAME eq python*" /F >nul 2>&1
      )
    )
  )
  del /q "pikpak\runtime\picker\server.pid" >nul 2>&1
  echo 已停止后台网页后端（不影响常驻隧道和下载器）。
) else (
  echo 未发现运行中的后台网页后端。
)
timeout /t 2 /nobreak >nul
goto finish

:passthrough
call :check_env || goto fail_pause
%PY_CMD% -m pikpak.picker %*
goto done

:pc
call :check_env || goto fail_pause
%PY_CMD% -m pikpak.picker
goto done

:lan
call :check_env || goto fail_pause
%PY_CMD% -m pikpak.picker --lan
goto done

:tunnel
call :check_env || goto fail_pause
%PY_CMD% -m pikpak.picker --tunnel
goto done

:restart
call :check_env || goto fail_pause
if exist "pikpak\runtime\picker\server.pid" (
  for /f "usebackq tokens=1" %%P in ("pikpak\runtime\picker\server.pid") do (
    echo %%P| findstr /R "^[0-9][0-9]*$" >nul && (
      tasklist /FI "PID eq %%P" /FI "IMAGENAME eq python*" /FO CSV /NH 2>nul | findstr /I "python" >nul && (
        taskkill /FI "PID eq %%P" /FI "IMAGENAME eq python*" /F >nul 2>&1
      )
    )
  )
  del /q "pikpak\runtime\picker\server.pid" >nul 2>&1
  timeout /t 1 /nobreak >nul
)
if exist "pikpak\runtime\picker\tunnel_state.json" (
  %PY_CMD% -m pikpak.picker --tunnel --no-browser
) else (
  %PY_CMD% -m pikpak.picker --no-browser
)
goto done

:resume
call :check_env || goto fail_pause
if not exist "pikpak\runtime\task.json" if not exist "pikpak\runtime\queue.json" (
  echo [提示] 未找到待续跑任务（pikpak\runtime\task.json 或 queue.json 不存在）。
  echo 请先在网页工作台导入登录态并添加下载任务。
  goto fail_pause
)
powershell -NoProfile -Command "try { Start-Process -FilePath $env:PY_EXE -ArgumentList '-m','pikpak','resume' -WorkingDirectory (Get-Location).Path -WindowStyle Hidden -ErrorAction Stop } catch { Write-Error $_.Exception.Message; exit 1 }"
set "result=%errorlevel%"
if not "%result%"=="0" (
  echo [错误] 后台启动下载器失败（退出码 %result%）。
  pause
  goto finish
)
echo 已在后台启动下载器，可在网页工作台顶部进度条查看状态。
timeout /t 2 /nobreak >nul
goto finish

:stop_tunnel
call :check_env || goto fail_pause
%PY_CMD% -m pikpak.picker --stop-tunnel
set "result=%errorlevel%"
if "%result%"=="0" (
  timeout /t 2 /nobreak >nul
) else (
  pause
)
goto finish

:rotate_token
call :check_env || goto fail_pause
%PY_CMD% -m pikpak.picker --rotate-token
set "result=%errorlevel%"
if "%result%"=="0" (
  timeout /t 2 /nobreak >nul
) else (
  pause
)
goto finish

:fail_pause
set "result=1"
pause
goto finish

:done
set "result=%errorlevel%"
if not "%result%"=="0" pause
goto finish

:quit
set "result=0"

:finish
popd
exit /b %result%
