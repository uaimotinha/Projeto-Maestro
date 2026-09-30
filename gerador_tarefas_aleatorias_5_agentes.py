# gerador_tarefas_aleatorias_5_agentes.py
"""
============================================================
GERADOR DE TAREFAS ALEATÓRIAS - 5 AGENTES SELECIONADOS
============================================================

Este script segue o MESMO padrão de
'teste_servidor_inteligencia_aleatorio.py' (mesmo formato de
comando moveto()/say()/do(), mesma validação contra o database,
mesmo endpoint POST /addactions, mesma sincronização esperando
/actions ficar vazio antes de enviar a próxima lista).

A diferença é que o catálogo de ações é restrito a apenas 5
agentes do database/agents.json:

    ROBÔS (type == "robot")
        - id 16  | kinova     | r2 kinova robotic_arm  (braço fixo)
        - id 69  | mobile     | r3 mobile ai            (robô móvel)

    IOT ATUADORES (prefix == "iot_actuator")
        - id 664 | lamp        | iot_actuator lamp living_room
        - id 206 | ac_outlet   | iot_actuator ac_outlet living_room
        - id 207 | ac_kitchen  | iot_actuator ac_kitchen kitchen

Cada LISTA gerada pode conter tarefas de agentes DIFERENTES
misturadas (ex.: uma ação do robô móvel, seguida de uma ação
de um atuador IoT, seguida de uma ação do braço robótico), pois
o próprio actionmanager.py já processa a lista item a item,
lendo o campo id_agent de cada comando individualmente.

Uso:
    python gerador_tarefas_aleatorias_5_agentes.py
"""

import random
import json
import os
import time
import requests

BASE_URL = "http://127.0.0.1:8000"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DATABASE_DIR = os.path.join(SCRIPT_DIR, "database")

TIMEOUT = 5
INTERVALO_ESPERA = 1.0

# ------------------------------------------------------------
# IDs dos 5 agentes considerados para este cenário.
# (2 robôs + 3 IoT atuadores, conforme combinado)
# ------------------------------------------------------------
AGENTES_SELECIONADOS_IDS = {16, 69, 664, 206, 207}

MIN_LISTAS = 3
MAX_LISTAS = 6
MIN_TAREFAS_POR_LISTA = 3
MAX_TAREFAS_POR_LISTA = 6

MENSAGENS = [
    "Assistance routine is being executed.",
    "The environment is being checked.",
    "The requested action is in progress.",
    "The assistive routine has been completed.",
    "The current context was processed successfully.",
]


# ============================================================
# CARREGAMENTO DO DATABASE
# ============================================================

def carregar_json(nome_arquivo):
    caminho = os.path.join(DATABASE_DIR, nome_arquivo)
    with open(caminho, "r", encoding="utf-8") as arquivo:
        return json.load(arquivo)


def carregar_database():
    return {
        "agents": carregar_json("agents.json").get("agents", []),
        "rooms": carregar_json("rooms.json").get("rooms", []),
        "objects": carregar_json("objects.json").get("objects", []),
    }


def indice_database(db):
    # Filtra desde já apenas os 5 agentes combinados.
    agentes = [
        a for a in db["agents"]
        if a.get("id") in AGENTES_SELECIONADOS_IDS
    ]
    salas = db["rooms"]
    objetos = db["objects"]

    return {
        "agents_by_name": {
            a.get("name", {}).get("first_name", "").lower(): a
            for a in agentes
            if a.get("name", {}).get("first_name")
        },
        "room_names": {
            r.get("name", "").lower()
            for r in salas
            if r.get("name")
        },
        "object_names": {
            o.get("name", "").lower()
            for o in objetos
            if o.get("name")
        },
        "human_names": [
            a.get("name", {}).get("first_name", "").lower()
            for a in db["agents"]
            if a.get("type") == "human"
            and a.get("name", {}).get("first_name")
        ],
    }


# ============================================================
# VALIDAÇÃO DE COMANDOS (idêntica em espírito ao teste original)
# ============================================================

def acao_permitida(indice, tipo, agente_nome, acao_do=None):
    agente = indice["agents_by_name"].get(agente_nome.lower())
    if not agente:
        return False

    permitidas = agente.get("allowed_actions")
    if not isinstance(permitidas, dict):
        return False

    if tipo == "moveto":
        return permitidas.get("moveto") is True

    if tipo == "say":
        return permitidas.get("say") is True

    if tipo == "do":
        permitidas_do = permitidas.get("do", [])
        normalizada = (acao_do or "").strip().lower().replace(" ", "_")
        return normalizada in {
            str(a).strip().lower().replace(" ", "_")
            for a in permitidas_do
        }

    return False


def validar_comando(indice, comando):
    texto = comando.strip()

    try:
        funcao, parametros = texto.split("(", 1)
        funcao = funcao.strip().lower()
        parametros = parametros.rsplit(")", 1)[0]

        partes = [
            p.strip().strip('"').strip("'")
            for p in parametros.split(",")
        ]
    except ValueError:
        return False, f"Formato inválido: {comando}"

    if not partes or not partes[0]:
        return False, f"Agente ausente: {comando}"

    agente = partes[0].lower()

    if agente not in indice["agents_by_name"]:
        return False, f"Agente fora dos 5 selecionados: {agente}"

    if funcao == "moveto":
        if not acao_permitida(indice, "moveto", agente):
            return False, f"{agente} não possui permissão para moveto"

        if len(partes) < 2 or not partes[1]:
            return False, "moveto sem destino"

        destino = partes[1].lower()
        destinos_validos = (
            indice["room_names"]
            | indice["object_names"]
            | set(indice["agents_by_name"].keys())
        )

        if destino not in destinos_validos:
            return False, f"Destino inexistente no database: {destino}"

        return True, ""

    if funcao == "say":
        if not acao_permitida(indice, "say", agente):
            return False, f"{agente} não possui permissão para say"

        if len(partes) < 2 or not partes[1]:
            return False, "say sem mensagem"

        return True, ""

    if funcao == "do":
        if len(partes) < 2:
            return False, "do sem ação"

        if not acao_permitida(indice, "do", agente, partes[1]):
            return False, f"Ação '{partes[1]}' não é permitida para {agente}"

        return True, ""

    return False, f"Função não suportada pelo Action Manager: {funcao}"


def validar_lista(indice, lista):
    if len(lista["acoes"]) < 3:
        raise ValueError(
            f"A lista '{lista['descricao']}' possui menos de 3 tarefas."
        )

    for comando in lista["acoes"]:
        valido, motivo = validar_comando(indice, comando)
        if not valido:
            raise ValueError(
                f"Comando inválido na lista '{lista['descricao']}': "
                f"{comando} | {motivo}"
            )


# ============================================================
# CATÁLOGO DE AÇÕES RESTRITO AOS 5 AGENTES
# ============================================================

def objetos_interacao(db):
    itens = []

    for objeto in db["objects"]:
        recursos = objeto.get("resources", {})
        interacoes = recursos.get("supported_interactions")
        if not interacoes:
            interacoes = recursos.get("interactions")

        if isinstance(interacoes, list):
            itens.extend(
                str(item).strip()
                for item in interacoes
                if str(item).strip()
            )

    return list(dict.fromkeys(itens))


def montar_catalogo_acoes(db, indice):
    """
    Cria candidatos somente a partir de allowed_actions dos 5
    agentes selecionados (2 robôs + 3 IoT atuadores). Os
    parâmetros extras (destinos, alvos, itens) só usam entidades
    que realmente existem no database.
    """
    catalogo = []

    salas = sorted(indice["room_names"])
    objetos = sorted(indice["object_names"])
    humanos = sorted(indice["human_names"])
    interacoes = objetos_interacao(db)

    nomes_agentes = sorted(indice["agents_by_name"].keys())
    destinos = sorted(set(salas) | set(objetos) | set(nomes_agentes))

    for agente_nome, agente in indice["agents_by_name"].items():
        allowed = agente.get("allowed_actions")

        if not isinstance(allowed, dict):
            continue

        if allowed.get("moveto") is True:
            for destino in destinos:
                if destino != agente_nome:
                    catalogo.append(f'moveto("{agente_nome}", "{destino}")')

        if allowed.get("say") is True:
            for mensagem in MENSAGENS:
                catalogo.append(f'say("{agente_nome}", "{mensagem}")')

        for acao in allowed.get("do", []):
            acao_norm = str(acao).strip().lower().replace(" ", "_")

            if acao_norm in {"turn_on", "turn_off", "read"}:
                catalogo.append(f'do("{agente_nome}", "{acao_norm}")')

            elif acao_norm in {"pick_up", "drop"}:
                if interacoes:
                    for item in interacoes:
                        catalogo.append(
                            f'do("{agente_nome}", "{acao_norm}", "{item}")'
                        )

            elif acao_norm in {"feeding", "transport"}:
                alvos = humanos or nomes_agentes
                for alvo in alvos:
                    if alvo != agente_nome:
                        catalogo.append(
                            f'do("{agente_nome}", "{acao_norm}", "{alvo}")'
                        )

            else:
                catalogo.append(f'do("{agente_nome}", "{acao_norm}")')

    return list(dict.fromkeys(catalogo))


# ============================================================
# GERAÇÃO DAS LISTAS ALEATÓRIAS (misturando agentes na mesma lista)
# ============================================================

def gerar_listas_aleatorias():
    db = carregar_database()
    indice = indice_database(db)

    if not indice["agents_by_name"]:
        raise RuntimeError(
            "Nenhum dos 5 agentes selecionados foi encontrado em "
            "database/agents.json. Verifique os IDs em "
            "AGENTES_SELECIONADOS_IDS."
        )

    catalogo = montar_catalogo_acoes(db, indice)

    if len(catalogo) < MIN_TAREFAS_POR_LISTA:
        raise RuntimeError(
            "O database não possui ações válidas suficientes para "
            "os 5 agentes selecionados."
        )

    quantidade_listas = random.randint(MIN_LISTAS, MAX_LISTAS)

    listas = []

    for numero in range(1, quantidade_listas + 1):
        quantidade_tarefas = random.randint(
            MIN_TAREFAS_POR_LISTA,
            min(MAX_TAREFAS_POR_LISTA, len(catalogo)),
        )

        # random.sample garante ações distintas dentro da MESMA
        # lista, mas como o catálogo mistura os 5 agentes, o
        # resultado naturalmente intercala tarefas de agentes
        # diferentes na mesma lista (ex: robô móvel + lâmpada +
        # braço robótico no mesmo cenário).
        acoes = random.sample(catalogo, quantidade_tarefas)

        agentes_da_lista = sorted({
            acao.split("(", 1)[1].split(",", 1)[0].strip().strip('"')
            for acao in acoes
        })

        lista = {
            "id_lista": numero,
            "descricao": (
                f"Cenário aleatório {numero} "
                f"(agentes: {', '.join(agentes_da_lista)})"
            ),
            "acoes": acoes,
        }

        validar_lista(indice, lista)
        listas.append(lista)

    return listas


# ============================================================
# ENVIO AO SERVIDOR (mesmo padrão do teste original)
# ============================================================

def montar_payload(lista):
    return {"addactions": "\n".join(lista["acoes"])}


def consultar_actions():
    try:
        response = requests.get(f"{BASE_URL}/actions", timeout=TIMEOUT)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as erro:
        print(f"[ERRO] Falha ao consultar /actions: {erro}")
        return None


def actions_esta_vazio():
    data = consultar_actions()

    if not data:
        return True

    addactions = data.get("addactions")

    if addactions is None or addactions == []:
        return True

    if isinstance(addactions, str) and not addactions.strip():
        return True

    return False


def aguardar_actions_vazio():
    while not actions_esta_vazio():
        print("[AGUARDANDO] actions.json ainda ocupado...")
        time.sleep(INTERVALO_ESPERA)


def enviar_lista(lista, numero, total):
    payload = montar_payload(lista)

    print("\n" + "=" * 72)
    print(f"LISTA {numero}/{total} | {lista['descricao']}")
    print("=" * 72)

    for i, acao in enumerate(lista["acoes"], start=1):
        print(f"  {i}. {acao}")

    inicio = time.perf_counter()

    try:
        response = requests.post(
            f"{BASE_URL}/addactions",
            json=payload,
            timeout=TIMEOUT,
        )
        fim = time.perf_counter()

        print(f"\nStatus HTTP: {response.status_code}")
        print(f"Tempo de resposta do cliente: {fim - inicio:.6f} s")
        print(f"Resposta do servidor: {response.text}")

        response.raise_for_status()
        return True

    except requests.RequestException as erro:
        print(f"[ERRO] Falha ao enviar lista: {erro}")
        return False


def executar_listas(listas):
    if len(listas) < 3:
        raise ValueError("O teste deve conter no mínimo 3 listas.")

    print(f"\nDatabase validado. {len(listas)} listas serão executadas.")

    for numero, lista in enumerate(listas, start=1):
        aguardar_actions_vazio()

        if not enviar_lista(lista, numero, len(listas)):
            print("[ERRO] Teste interrompido.")
            return

        print(
            "\nLista enviada. A próxima somente será enviada "
            "quando /actions estiver vazio."
        )
        time.sleep(INTERVALO_ESPERA)

    print("\nTodas as listas do teste foram enviadas.")


if __name__ == "__main__":
    print(
        "Dica (análise de 20/08/2026, itens 9-10): antes de uma "
        "rodada de coleta definitiva, defina um EXPERIMENT_ID no "
        "servidor (export EXPERIMENT_ID=meu_run_01) e rode "
        "'python kafka_warmup.py' para aquecer o Kafka.\n"
    )

    listas = gerar_listas_aleatorias()

    print("\nCenários aleatórios gerados nesta execução (5 agentes):")
    for lista in listas:
        print(f"- Lista {lista['id_lista']}: {len(lista['acoes'])} tarefas | {lista['descricao']}")

    executar_listas(listas)
