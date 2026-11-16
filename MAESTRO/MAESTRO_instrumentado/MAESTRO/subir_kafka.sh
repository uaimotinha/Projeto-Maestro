#!/bin/bash
# subir_kafka.sh
#
# Sobe o Kafka do MAESTRO detectando automaticamente o IP desta
# máquina na rede atual, e usando esse IP como MAESTRO_HOST - assim
# agentes/geradores em outras máquinas conseguem se conectar sem
# você precisar editar nada toda vez que troca de rede (Wi-Fi de
# casa, do trabalho, etc.).
#
# Uso:
#   ./subir_kafka.sh
#
# Se preferir travar o IP manualmente (ex.: IP fixo reservado no
# roteador), exporte MAESTRO_HOST antes de chamar este script - ele
# respeita um valor já definido e só detecta automaticamente quando
# a variável ainda não existe:
#
#   export MAESTRO_HOST=192.168.0.10
#   ./subir_kafka.sh
#
# IMPORTANTE: se você trocar de rede com o Kafka já rodando (ex.:
# saiu do Wi-Fi de casa e entrou no do trabalho), rode este script
# de novo - ele detecta o IP novo e reinicia só o container do
# Kafka para aplicar (docker compose up -d recria automaticamente
# quando a configuração muda). O histórico de mensagens no volume
# kafka-data não é afetado.

set -e

cd "$(dirname "$0")"

if [ -z "$MAESTRO_HOST" ]; then
    MAESTRO_HOST=$(python3 detectar_ip.py)
    export MAESTRO_HOST
fi

echo "============================================================"
echo "Kafka será anunciado em: ${MAESTRO_HOST}:9092"
echo "Kafka UI: http://${MAESTRO_HOST}:8080"
echo "============================================================"

docker compose up -d
