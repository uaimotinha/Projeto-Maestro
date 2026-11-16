"""
============================================================
SIMULADOR DE AGENTE EXTERNO - APENAS PARA TESTE
============================================================

Este script NÃO faz parte da arquitetura do MAESTRO. Ele existe
só para você testar a Etapa 4 (fluxo orientado a eventos) sem
precisar de um robô/agente real conectado.

Ele se comporta como um agente externo qualquer: fala com o
servidor MAESTRO SOMENTE via REST (igual a um robô real faria),
observando quando uma tarefa nova aparece e reportando o
progresso dela com PUT /taskactions/status.

Fluxo simulado para cada tarefa nova encontrada:

    1. Espera TASK_PICKUP_DELAY segundos (simula o agente
       "percebendo" a tarefa - troque por como seu agente real
       de fato descobre tarefas, se for diferente disto).
    2. PUT /taskactions/status  {"status": "busy"}
    3. Espera EXECUTION_DELAY segundos (simula a execução física
       da ação - andar até um lugar, falar, etc.).
    4. PUT /taskactions/status  {"status": "success"}

Isso é o suficiente para o actionmanager.py (agora orientado a
eventos) reagir em tempo real, sem polling.

Uso:
    python simulate_agent.py
"""

import time
import requests

BASE_URL = 'http://127.0.0.1:8000'

TASK_PICKUP_DELAY = 1.0
EXECUTION_DELAY = 2.0

# Polling aqui É intencional e aceitável: este script simula um
# AGENTE EXTERNO (fora do MAESTRO), que continua falando só REST,
# exatamente como pedido. Não faz parte do barramento de eventos
# interno que estamos otimizando.
WATCH_INTERVAL = 0.5


def get_current_task():
    try:
        r = requests.get(f'{BASE_URL}/taskactions')
        if r.status_code == 200:
            return r.json()
    except requests.RequestException as e:
        print(f"[AGENTE] Erro ao consultar tarefa: {e}")
    return None


def set_status(status):
    try:
        r = requests.put(
            f'{BASE_URL}/taskactions/status',
            json={"status": status}
        )
        print(f"[AGENTE] PUT /taskactions/status -> {status} "
              f"({r.status_code})")
    except requests.RequestException as e:
        print(f"[AGENTE] Erro ao atualizar status: {e}")


def main():
    print("Simulador de agente externo iniciado.")
    print("Observando novas tarefas via REST "
          f"(a cada {WATCH_INTERVAL}s)...\n")

    last_seen_task_id = None

    while True:
        task_data = get_current_task()

        if task_data and 'taskactions' in task_data:
            for action in task_data['taskactions']:
                task_id = action.get('id_task')
                status = action.get('status')

                if (
                    task_id is not None
                    and task_id != last_seen_task_id
                    and status == 'new'
                ):
                    print(
                        f"\n[AGENTE] Nova tarefa detectada: "
                        f"id={task_id} | ação={action.get('action')}"
                    )

                    last_seen_task_id = task_id

                    time.sleep(TASK_PICKUP_DELAY)
                    set_status('busy')

                    time.sleep(EXECUTION_DELAY)
                    set_status('success')

        time.sleep(WATCH_INTERVAL)


if __name__ == "__main__":
    main()
