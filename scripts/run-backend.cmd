@echo off
title AgentScope Backend (port 8000)
cd /d H:\githubrespositry\agentscope\examples\agent_service
set PIP_TARGET=
set PYTHONPATH=
echo Starting agent service backend...
H:\githubrespositry\agentscope\.venv\Scripts\python.exe main.py
echo.
echo Backend exited. Press any key to close.
pause >nul
