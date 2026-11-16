# kafka_warmup.py
"""
============================================================
WARM-UP MANUAL DO KAFKA (item 10 da análise de 20/08/2026)
============================================================

O actionmanager.py já chama eventbus.warmup() automaticamente
assim que sobe e o broker fica disponível. Este script existe
para os casos em que você quer AQUECER de novo sem reiniciar o
actionmanager - por exemplo, ao iniciar uma nova rodada de
coleta (novo EXPERIMENT_ID) com o mesmo processo já rodando há
horas, ou antes de repetir o experimento depois de uma correção.

Rode antes de começar a gerar tarefas de verdade
(gerador_tarefas_aleatorias_5_agentes.py), para que a primeira
publicação real em cada tópico não fique artificialmente lenta
(criação automática de tópico + propagação de metadados no
broker) e não contamine as métricas de latência do experimento.

Uso:
    python kafka_warmup.py
"""

import eventbus

if __name__ == "__main__":
    ok = eventbus.warmup(verbose=True)
    if ok:
        print("Pronto: pode iniciar a coleta experimental.")
    else:
        print(
            "Aviso: broker Kafka indisponível. Suba o Kafka "
            "(docker compose up -d) e rode este script de novo "
            "antes de iniciar o experimento."
        )
