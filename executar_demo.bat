@echo off
setlocal
cd /d "%~dp0"
where python >nul 2>nul
if errorlevel 1 (
    echo Python nao encontrado no PATH.
    exit /b 1
)
echo === Testes automatizados ===
python -m unittest discover -s tests -v
if errorlevel 1 exit /b 1
echo.
echo === Cenario sem conflitos ===
python run_ticketing.py --scenario independent
if errorlevel 1 exit /b 1
echo.
echo === Cenario com conflito de ordem ===
python run_ticketing.py --scenario conflict
if errorlevel 1 exit /b 1
echo.
echo Concluido. Confira os relatorios em logs\
endlocal
