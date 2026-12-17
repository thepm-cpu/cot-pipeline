@echo off
REM ---------------------------------------------------------------
REM  Runs the daily update on its own and writes everything it says
REM  into update_log.txt, so you can read afterwards what happened.
REM
REM  --yes means it never stops to ask about cost. A normal day is
REM  a few cents. If you have been offline for weeks, the backlog
REM  is bigger, so check the log after a long gap.
REM ---------------------------------------------------------------

cd /d "%~dp0"

echo. >> update_log.txt
echo ================= %date% %time% ================= >> update_log.txt

if "%DATABENTO_API_KEY%"=="" (
  echo NO DATABENTO_API_KEY found. >> update_log.txt
  echo Set it as a permanent user variable, or add a set line here. >> update_log.txt
)

python pipeline.py update --yes >> update_log.txt 2>&1

echo finished with code %errorlevel% >> update_log.txt
