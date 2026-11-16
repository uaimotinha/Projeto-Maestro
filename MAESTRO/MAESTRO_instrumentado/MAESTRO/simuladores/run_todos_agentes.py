# run_todos_agentes.py
"""
============================================================
ORQUESTRADOR OPCIONAL - SOBE OS 5 AGENTES NA MESMA MÁQUINA
============================================================

Os 5 simuladores são arquivos 100% independentes entre si:

    simulador_agente_16_kinova.py
    simulador_agente_69_mobile.py
    simulador_agente_664_lamp.py
    simulador_agente_206_ac_outlet.py
    simulador_agente_207_ac_kitchen.py

Cada um pode ser copiado sozinho para uma máquina diferente e
executado direto (só precisa de 'requests' instalado). Esse é o
uso principal pensado para o cenário de 5 máquinas físicas
distintas:

    # em cada máquina, um agente:
    python simulador_agente_16_kinova.py --server http://IP_DO_SERVIDOR:8000

Este arquivo aqui é só uma CONVENIÊNCIA para quando você quiser
testar os 5 simuladores ao mesmo tempo na SUA PRÓPRIA máquina,
sem abrir 5 terminais manualmente. Ele importa os 5 scripts
(via importlib, pois os nomes começam com número e não são
importáveis com 'import' normal) e roda cada um em uma thread.

Uso (mesma máquina do servidor):
    python run_todos_agentes.py

Uso (servidor em outra máquina):
    python run_todos_agentes.py --server http://IP_DO_SERVIDOR:8000
    # ou:
    export MAESTRO_SERVER_URL=http://IP_DO_SERVIDOR:8000
    python run_todos_agentes.py
"""

import importlib.util
import os
import sys
import threading

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

ARQUIVOS_AGENTES = [
    "simulador_agente_16_kinova.py",
    "simulador_agente_69_mobile.py",
    "simulador_agente_664_lamp.py",
    "simulador_agente_206_ac_outlet.py",
    "simulador_agente_207_ac_kitchen.py",
]


def resolve_base_url():
    """Mesma lógica de resolução usada dentro de cada simulador."""
    args = sys.argv[1:]

    for i, arg in enumerate(args):
        if arg == "--server" and i + 1 < len(args):
            return args[i + 1].rstrip("/")
        if arg.startswith("--server="):
            return arg.split("=", 1)[1].rstrip("/")

    return os.environ.get(
        "MAESTRO_SERVER_URL", "http://127.0.0.1:8000"
    ).rstrip("/")


def resolve_kafka_bootstrap():
    """Mesma lógica de resolução de --kafka usada em cada simulador."""
    args = sys.argv[1:]

    for i, arg in enumerate(args):
        if arg == "--kafka" and i + 1 < len(args):
            return args[i + 1].rstrip("/")
        if arg.startswith("--kafka="):
            return arg.split("=", 1)[1].rstrip("/")

    return os.environ.get(
        "MAESTRO_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    ).rstrip("/")


def carregar_modulo(nome_arquivo):
    """
    Carrega um dos scripts standalone como módulo Python, sem
    executar o bloco 'if __name__ == "__main__"' dele (usamos
    apenas a classe AgentSimulator e as constantes definidas
    no topo do arquivo).
    """
    caminho = os.path.join(SCRIPT_DIR, nome_arquivo)
    nome_modulo = nome_arquivo.replace(".py", "")

    spec = importlib.util.spec_from_file_location(nome_modulo, caminho)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def main():
    servidor = resolve_base_url()
    kafka_bootstrap = resolve_kafka_bootstrap()

    print("=" * 72)
    print("Subindo os 5 simuladores de agente (2 robôs + 3 IoT atuadores)")
    print(f"Servidor MAESTRO (REST): {servidor}")
    print(f"Kafka bootstrap: {kafka_bootstrap}")
    print("=" * 72)

    threads = []

    for nome_arquivo in ARQUIVOS_AGENTES:
        modulo = carregar_modulo(nome_arquivo)

        simulador = modulo.AgentSimulator(
            agent_id=modulo.AGENT_ID,
            agent_label=modulo.AGENT_LABEL,
            pickup_delay=modulo.PICKUP_DELAY,
            execution_delay=modulo.EXECUTION_DELAY,
            base_url=servidor,
            kafka_bootstrap=kafka_bootstrap,
        )

        t = threading.Thread(
            target=simulador.run,
            name=f"agente-{modulo.AGENT_ID}",
            daemon=True,
        )
        threads.append(t)
        t.start()

        print(f"  -> Agente {modulo.AGENT_ID} ({modulo.AGENT_LABEL}) iniciado.")

    print("\nTodos os 5 agentes estão ativos e observando o servidor.")
    print("Pressione Ctrl+C para encerrar.\n")

    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        print("\nEncerrando simuladores...")


if __name__ == "__main__":
    main()
