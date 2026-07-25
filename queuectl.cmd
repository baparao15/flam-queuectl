@echo off
REM Windows convenience shim for local development. The graded path is
REM queuectl.sh / `pip install -e .` on a POSIX machine.
setlocal
set "PYTHONPATH=%~dp0src;%PYTHONPATH%"
python -m queuectl %*
