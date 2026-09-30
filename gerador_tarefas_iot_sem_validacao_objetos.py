"""Envia listas IoT sem verificar objetos em /objects (MAESTRO(2)).

Exemplos:
  python gerador_tarefas_iot_sem_validacao_objetos.py --dry-run --listas 3
  python gerador_tarefas_iot_sem_validacao_objetos.py --server http://IP_DO_MAESTRO:8000 --listas 5

Usa somente a biblioteca padrão do Python. O objeto é apenas contexto do cenário,
não um parâmetro de do(): os atuadores deste MAESTRO aceitam turn_on/turn_off.
"""

import argparse
import json
import random
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


# Edite os cenários conforme os dispositivos e objetos de seu ambiente.
# As referências em 'objetos' documentam o contexto, mas não são consultadas.
# Não use um objeto como destino de do(): nesta versão os atuadores não têm
# ações para manipular objetos físicos.
CENARIOS = {
    "sala": {
        "objetos": {"sofa": "living_room"},
        "acoes": [("lamp", "turn_on"), ("ac_outlet", "turn_on"),
                  ("ac_outlet", "turn_off"), ("lamp", "turn_off")],
    },
    "cozinha": {
        "objetos": {"refrigerator": "kitchen"},
        "acoes": [("ac_kitchen", "turn_on"), ("ac_kitchen", "turn_off")],
    },
    "ambientes": {
        "objetos": {"sofa": "living_room", "refrigerator": "kitchen"},
        "acoes": [("lamp", "turn_on"), ("ac_outlet", "turn_on"),
                  ("ac_kitchen", "turn_on"), ("ac_kitchen", "turn_off"),
                  ("ac_outlet", "turn_off"), ("lamp", "turn_off")],
    },
}

AGENTES_IOT = {"lamp": 664, "ac_outlet": 206, "ac_kitchen": 207}


def requisitar(base, rota, dados=None):
    corpo = json.dumps(dados, ensure_ascii=False).encode("utf-8") if dados is not None else None
    pedido = Request(base + rota, data=corpo,
                     headers={"Content-Type": "application/json"} if corpo else {},
                     method="POST" if corpo else "GET")
    try:
        with urlopen(pedido, timeout=10) as resposta:
            return json.load(resposta)
    except HTTPError as erro:
        # Neste servidor, GET /actions vazio pode responder 404.
        if rota == "/actions" and dados is None and erro.code == 404:
            return {"addactions": []}
        raise RuntimeError(f"Falha em {rota}: HTTP {erro.code}") from erro
    except (URLError, TimeoutError) as erro:
        raise RuntimeError(f"Falha em {rota}: {erro}") from erro


def registros(resposta, chave):
    if isinstance(resposta, list):
        return resposta
    if isinstance(resposta, dict) and isinstance(resposta.get(chave), list):
        return resposta[chave]
    raise ValueError(f"Formato inesperado de /{chave}: {resposta!r}")


def conferir_agentes(base, cenarios):
    agentes = registros(requisitar(base, "/agents"), "agents")
    por_id = {agente.get("id"): agente for agente in agentes}
    for nome, acao in {par for c in cenarios.values() for par in c["acoes"]}:
        agente = por_id.get(AGENTES_IOT[nome])
        if not agente or agente.get("type") != "iot":
            raise ValueError(f"Agente IoT {nome} (ID {AGENTES_IOT[nome]}) não encontrado")
        if (agente.get("name") or {}).get("first_name") != nome:
            raise ValueError(f"Nome incorreto do agente IoT ID {AGENTES_IOT[nome]}")
        if acao not in (agente.get("allowed_actions") or {}).get("do", []):
            raise ValueError(f"{nome} não permite do(..., {acao})")


def aguardar_livre(base, intervalo, timeout):
    prazo = time.monotonic() + timeout
    while True:
        resposta = requisitar(base, "/actions")
        if not isinstance(resposta, dict) or "addactions" not in resposta:
            raise ValueError(f"Formato inesperado de /actions: {resposta!r}")
        if resposta["addactions"] in (None, [], ""):
            return
        if time.monotonic() >= prazo:
            raise TimeoutError("Tempo esgotado aguardando /actions esvaziar")
        time.sleep(intervalo)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", default="http://127.0.0.1:8000")
    parser.add_argument("--listas", type=int, default=1, help="Quantidade de listas (padrão: 1)")
    parser.add_argument("--cenario", choices=["aleatorio", *CENARIOS], default="aleatorio")
    parser.add_argument("--intervalo", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=600.0,
                        help="Espera máxima de /actions em segundos (padrão: 600)")
    parser.add_argument("--seed", type=int, help="Semente para reproduzir os cenários aleatórios")
    parser.add_argument("--dry-run", action="store_true", help="Mostra as listas sem enviar")
    args = parser.parse_args()
    if args.listas < 1 or args.intervalo <= 0 or args.timeout <= 0:
        parser.error("--listas >= 1, --intervalo > 0 e --timeout > 0 são obrigatórios")
    base = args.server.rstrip("/")
    cenarios = CENARIOS if args.cenario == "aleatorio" else {args.cenario: CENARIOS[args.cenario]}
    conferir_agentes(base, cenarios)
    # Nesta versão, não consultamos /objects; permanecem as checagens dos agentes.
    sorteio = random.Random(args.seed)

    for numero in range(1, args.listas + 1):
        titulo = sorteio.choice(list(cenarios))
        cenario = cenarios[titulo]
        lista = [f'do({json.dumps(nome)}, {json.dumps(acao)})' for nome, acao in cenario["acoes"]]
        print(f"\nLista {numero}/{args.listas} | cenário: {titulo}", flush=True)
        for linha in lista:
            print(linha, flush=True)
        if not args.dry_run:
            aguardar_livre(base, args.intervalo, args.timeout)
            print(requisitar(base, "/addactions", {"addactions": "\n".join(lista)}), flush=True)
            time.sleep(args.intervalo)
    if not args.dry_run:
        aguardar_livre(base, args.intervalo, args.timeout)
        print("Listas retiradas de /actions. Confira os status finais em /taskactions.")


if __name__ == "__main__":
    main()
