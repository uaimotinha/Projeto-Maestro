@echo off
REM subir_kafka.bat
REM
REM Sobe o Kafka do MAESTRO detectando automaticamente o IP desta
REM maquina na rede atual, e usando esse IP como MAESTRO_HOST - assim
REM agentes/geradores em outras maquinas conseguem se conectar sem
REM voce precisar editar nada toda vez que troca de rede (Wi-Fi de
REM casa, do trabalho, etc.).
REM
REM Uso (duplo clique ou pelo terminal):
REM   subir_kafka.bat
REM
REM Se preferir travar o IP manualmente, defina MAESTRO_HOST antes de
REM chamar este script - ele so detecta automaticamente quando a
REM variavel ainda nao existe:
REM
REM   set MAESTRO_HOST=192.168.0.10
REM   subir_kafka.bat
REM
REM IMPORTANTE: se voce trocar de rede com o Kafka ja rodando (ex.:
REM saiu do Wi-Fi de casa e entrou no do trabalho), rode este script
REM de novo - ele detecta o IP novo e reinicia so o container do
REM Kafka para aplicar. O historico de mensagens no volume kafka-data
REM nao e afetado.

cd /d "%~dp0"

if "%MAESTRO_HOST%"=="" (
    for /f %%i in ('python detectar_ip.py') do set MAESTRO_HOST=%%i
)

echo ============================================================
echo Kafka sera anunciado em: %MAESTRO_HOST%:9092
echo Kafka UI: http://%MAESTRO_HOST%:8080
echo ============================================================

docker compose up -d
