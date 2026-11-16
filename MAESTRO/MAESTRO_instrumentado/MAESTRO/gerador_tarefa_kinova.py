"""Envia uma tarefa isolada pick_up para o Kinova (ID 16) via MAESTRO.

Exemplos (CMD):
  python gerador_tarefa_kinova.py --dry-run
  python gerador_tarefa_kinova.py --server http://127.0.0.1:8000
  python gerador_tarefa_kinova.py --server http://IP_DO_SERVIDOR:8000 --objeto "red gummy bear"
  python gerador_tarefa_kinova.py --listas 5

Cada lista contém exatamente uma ação. Requer apenas Python 3.
"""

import argparse
import json
import random
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

# Edite os nomes aqui; não há consulta nem validação em /objects.
OBJETOS_DISPONIVEIS = [
    "red gummy bear",
    "green gummy bear",
    "yellow gummy bear",
]
KINOVA_ID = 16


def requisitar(base, rota, dados=None):
    corpo = json.dumps(dados).encode("utf-8") if dados is not None else None
    req = Request(
        base + rota,
        data=corpo,
        headers={"Content-Type": "application/json"} if corpo is not None else {},
        method="POST" if corpo is not None else "GET",
    )
    try:
        with urlopen(req, timeout=10) as resposta:
            return json.load(resposta)
    except HTTPError as erro:
        # O MAESTRO devolve 404 em GET /actions quando ainda não existe lista.
        if rota == "/actions" and dados is None and erro.code == 404:
            return {"addactions": []}
        raise RuntimeError(f"Falha em {rota}: HTTP {erro.code}") from erro
    except (URLError, TimeoutError) as erro:
        raise RuntimeError(f"Falha em {rota}: {erro}") from erro


def identificar_kinova(base):
    resposta = requisitar(base, "/agents")
    agentes = resposta if isinstance(resposta, list) else resposta.get("agents", [])
    if not isinstance(agentes, list):
        raise ValueError("Resposta de /agents inválida")
    agente = next((a for a in agentes if a.get("id") == KINOVA_ID), None)
    if not agente:
        raise ValueError(f"Kinova (ID {KINOVA_ID}) não encontrado em /agents")
    nome = agente.get("name", {}).get("first_name")
    if not isinstance(nome, str) or nome.lower() != "kinova":
        raise ValueError("O agente ID 16 não se chama kinova")
    if "pick_up" not in agente.get("allowed_actions", {}).get("do", []):
        raise ValueError("O Kinova não permite pick_up no cadastro de agentes")
    return nome


def aguardar_fila_livre(base, intervalo, limite):
    inicio = time.monotonic()
    while True:
        resposta = requisitar(base, "/actions")
        if not isinstance(resposta, dict) or "addactions" not in resposta:
            raise ValueError(f"Resposta de /actions inesperada: {resposta!r}")
        if resposta["addactions"] in (None, [], ""):
            return
        if time.monotonic() - inicio >= limite:
            raise TimeoutError("Tempo esgotado aguardando /actions esvaziar")
        time.sleep(intervalo)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", default="http://127.0.0.1:8000")
    parser.add_argument("--objeto", help="Objeto específico; por padrão, sorteia da lista editável")
    parser.add_argument("--listas", type=int, default=1, help="Quantidade de tarefas isoladas (padrão: 1)")
    parser.add_argument("--intervalo", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=600.0, help="Limite de espera da fila em segundos")
    parser.add_argument("--dry-run", action="store_true", help="Exibe sem enviar")
    args = parser.parse_args()
    if args.listas < 1 or args.intervalo <= 0 or args.timeout <= 0:
        parser.error("--listas >= 1, --intervalo > 0 e --timeout > 0 são obrigatórios")
    objetos = [x.strip() for x in OBJETOS_DISPONIVEIS if isinstance(x, str) and x.strip()]
    if not objetos:
        parser.error("OBJETOS_DISPONIVEIS precisa ter ao menos um item")
    if args.objeto and args.objeto not in objetos:
        parser.error("--objeto deve corresponder a um item de OBJETOS_DISPONIVEIS")
    base = args.server.rstrip("/")
    kinova = identificar_kinova(base)
    for numero in range(1, args.listas + 1):
        objeto = args.objeto or random.choice(objetos)
        acao = f'do({json.dumps(kinova, ensure_ascii=False)}, "pick_up", {json.dumps(objeto, ensure_ascii=False)})'
        print(f"Lista {numero}/{args.listas}: {acao}", flush=True)
        if args.dry_run:
            continue
        aguardar_fila_livre(base, args.intervalo, args.timeout)
        resultado = requisitar(base, "/addactions", {"addactions": acao})
        print(f"Enviada: {resultado}", flush=True)
        time.sleep(args.intervalo)
    if not args.dry_run:
        aguardar_fila_livre(base, args.intervalo, args.timeout)
        print("Fila livre. Confira o status da tarefa no MAESTRO para verificar o resultado.")


if __name__ == "__main__":
    main()
