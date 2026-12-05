@echo off
title AgentScope Launcher
echo ============================================
echo  AgentScope start-all (backend 8000 + WebUI 5173)
echo ============================================

REM ---- 1. Redis (Windows service, auto-start on boot) ----
netstat -ano | %SystemRoot%\System32\find.exe ":6379" | %SystemRoot%\System32\find.exe "LISTENING" >nul
if errorlevel 1 (
    echo [1/3] Starting Redis service...
    net start Redis
) else (
    echo [1/3] Redis already running (port 6379)
)

REM ---- 2. Backend agent_service (port 8000) ----
netstat -ano | %SystemRoot%\System32\find.exe ":8000" | %SystemRoot%\System32\find.exe "LISTENING" >nul
if errorlevel 1 (
    echo [2/3] Starting agent service backend...
    start "AgentScope-Backend" cmd /k "cd /d H:\githubrespositry\agentscope\examples\agent_service && set PIP_TARGET= && set PYTHONPATH= && H:\githubrespositry\agentscope\.venv\Scripts\python.exe main.py"
) else (
    echo [2/3] Backend already running (port 8000)
)

REM ---- 3. Web UI (frontend 5173 + BFF 3000) ----
netstat -ano | %SystemRoot%\System32\find.exe ":5173" | %SystemRoot%\System32\find.exe "LISTENING" >nul
if errorlevel 1 (
    echo [3/3] Starting Web UI...
    start "AgentScope-WebUI" cmd /k "cd /d H:\githubrespositry\agentscope\examples\web_ui && pnpm dev"
) else (
    echo [3/3] Web UI already running (port 5173)
)

echo.
echo Opening browser in 20s...
%SystemRoot%\System32\timeout.exe /t 20 /nobreak >nul
start http://localhost:5173/chat
echo.
echo Done. Keep the two service windows open; closing a window stops that service.
echo Backend API docs: http://localhost:8000/docs
pause
