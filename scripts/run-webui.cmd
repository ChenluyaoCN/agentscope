@echo off
title AgentScope WebUI (port 5173)
cd /d H:\githubrespositry\agentscope\examples\web_ui
set PATH=C:\Users\Administrator\.workbuddy\binaries\node\versions\22.22.2-6;%PATH%
echo Starting Web UI (pnpm dev)...
call "C:\Users\Administrator\.workbuddy\binaries\node\versions\22.22.2-6\pnpm.cmd" dev
echo.
echo Web UI exited. Press any key to close.
pause >nul
