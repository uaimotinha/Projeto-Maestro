"""Gera listas sequenciais para mobile (69) e kinova (16).

Execute na pasta do MAESTRO ou em outra máquina:
  python gerador_tarefas_mobile_kinova.py --server http://127.0.0.1:8000 --dry-run
  python gerador_tarefas_mobile_kinova.py --server http://IP_DO_SERVIDOR:8000 --listas 3

Requer apenas Python 3; lê os agentes/objetos do servidor pelos endpoints REST.
"""

import argparse
import json
import random
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

# Edite esta lista para incluir os objetos que o Kinova poderá pegar.
# O nome deve coincidir com uma interação em database/objects.json do MAESTRO.
OBJETOS_DISPONIVEIS = [
    "red gummy bear",
    "green gummy bear",
    "yellow gummy bear",
]

MOBILE_ID = 69
KINOVA_ID = 16


def requisitar(base, rota, dados=None):
    corpo = json.dumps(dados).encode("utf-8") if dados is not None else None
    req = Request(base + rota, data=corpo,
                  headers={"Content-Type": "application/json"} if corpo else {},
                  method="POST" if corpo else "GET")
    try:
        with urlopen(req, timeout=10) as resp:
            return json.load(resp)
    except HTTPError as exc:
        # GET /actions retorna 404 quando nenhuma lista foi registrada.
        if rota == "/actions" and dados is None and exc.code == 404:
            return {"addactions": []}
        raise RuntimeError(f"Falha em {rota}: {exc}") from exc
    except (URLError, TimeoutError) as exc:
        raise RuntimeError(f"Falha em {rota}: {exc}") from exc


def registros(resposta, chave):
    if isinstance(resposta, list):
        return resposta
    if isinstance(resposta, dict):
        valor = resposta.get(chave, [])
        if isinstance(valor, list):
            return valor
    raise ValueError(f"Resposta de /{chave} inesperada: {resposta!r}")


def primeiro_nome(agente):
    nome = agente.get("name", {})
    return nome.get("first_name") if isinstance(nome, dict) else None


def contexto(base, solicitante):
    agentes = registros(requisitar(base, "/agents"), "agents")
    por_id = {a.get("id"): a for a in agentes}
    for codigo, esperado in ((MOBILE_ID, "mobile"), (KINOVA_ID, "kinova")):
        agente = por_id.get(codigo)
        if not agente or primeiro_nome(agente).lower() != esperado:
            raise ValueError(f"Agente {codigo} ({esperado}) ausente de /agents")
    mobile, kinova = por_id[MOBILE_ID], por_id[KINOVA_ID]
    if mobile.get("allowed_actions", {}).get("moveto") is not True:
        raise ValueError("O mobile não permite moveto")
    acoes = kinova.get("allowed_actions", {}).get("do", [])
    if "pick_up" not in acoes:
        raise ValueError("O Kinova precisa permitir pick_up")
    humanos = {primeiro_nome(a).lower(): primeiro_nome(a)
              for a in agentes if a.get("type") == "human" and primeiro_nome(a)}
    if solicitante.lower() not in humanos:
        raise ValueError(f"Solicitante {solicitante!r} ausente; disponíveis: {', '.join(humanos)}")
    objetos = registros(requisitar(base, "/objects"), "objects")
    interacoes = set()
    for objeto in objetos:
        recursos = objeto.get("resources") or {}
        for campo in ("supported_interactions", "interactions"):
            interacoes.update(recursos.get(campo) or [])
    disponiveis = [o for o in OBJETOS_DISPONIVEIS if o in interacoes]
    if not disponiveis:
        raise ValueError("Nenhum item de OBJETOS_DISPONIVEIS existe nas interações de /objects")
    return primeiro_nome(mobile), primeiro_nome(kinova), humanos[solicitante.lower()], disponiveis


def comando(acao, *args):
    return f'{acao}({", ".join(json.dumps(valor, ensure_ascii=False) for valor in args)})'


def gerar_lista(mobile, kinova, solicitante, objeto):
    # O Action Manager espera cada ação terminar antes de iniciar a próxima.
    # A entrega do objeto ao mobile é implícita após pick_up neste cenário.
    return [
        comando("moveto", mobile, kinova),
        comando("do", kinova, "pick_up", objeto),
        comando("moveto", mobile, solicitante),
    ]


def aguardar_livre(base, intervalo, limite):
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
    parser.add_argument("--solicitante", default="eric", help="Primeiro nome de um humano do MAESTRO")
    parser.add_argument("--listas", type=int, default=3)
    parser.add_argument("--intervalo", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=600.0)
    parser.add_argument("--dry-run", action="store_true", help="Mostra as listas sem enviá-las")
    args = parser.parse_args()
    if args.listas < 1 or args.intervalo <= 0 or args.timeout <= 0:
        parser.error("--listas >= 1, --intervalo > 0 e --timeout > 0 são obrigatórios")
    base = args.server.rstrip("/")
    mobile, kinova, solicitante, objetos = contexto(base, args.solicitante)
    for numero in range(1, args.listas + 1):
        objeto = random.choice(objetos)
        lista = gerar_lista(mobile, kinova, solicitante, objeto)
        print(f"\nLista {numero}/{args.listas} | objeto: {objeto}", flush=True)
        for acao in lista:
            print(acao, flush=True)
        if not args.dry_run:
            aguardar_livre(base, args.intervalo, args.timeout)
            print(requisitar(base, "/addactions", {"addactions": "\n".join(lista)}), flush=True)
            # Evita consultar a fila antes de o servidor registrar a lista enviada.
            time.sleep(args.intervalo)
    if not args.dry_run:
        aguardar_livre(base, args.intervalo, args.timeout)
        print("Todas as listas foram consumidas pelo Action Manager.")


if __name__ == "__main__":
    main()
