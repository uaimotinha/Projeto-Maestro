"""Envia pedidos humanos ao MAESTRO para o Kinova pegar uma garrafa (bottle).

/agentrequests publica em maestro.agent.requests.

python gerador_solicitacoes_mobile_kinova.py --listas 3 --origem human_text
python gerador_solicitacoes_mobile_kinova.py --server http://IP:8000 --origem human_voice
human_voice representa uma transcrição de voz; este script não captura áudio.
"""
import argparse
import json
import time
import uuid
from urllib.request import Request, urlopen

from experiment_trace import record as trace_record

OBJETO = 'bottle'


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--server', default='http://127.0.0.1:8000')
    p.add_argument('--origem', choices=['human_text', 'human_voice'], default='human_text')
    p.add_argument('--listas', type=int, default=1)
    p.add_argument('--intervalo', type=float, default=1.0)
    p.add_argument('--dry-run', action='store_true')
    a = p.parse_args()
    if a.listas < 1 or a.intervalo < 0:
        p.error('--listas deve ser >= 1 e --intervalo >= 0')

    for i in range(a.listas):
        request_uid = str(uuid.uuid4())
        corpo = {'request_uid': request_uid, 'origem': a.origem, 'id_agent': 90, 'nome_informado': 'eric',
                 'conteudo': {'texto': f'Kinova, eu sou o Eric, eu quero que pegue {OBJETO}.'}}
        if a.dry_run:
            print(json.dumps(corpo, ensure_ascii=False))
        else:
            req = Request(a.server.rstrip('/') + '/agentrequests',
                          data=json.dumps(corpo, ensure_ascii=False).encode(),
                          headers={'Content-Type': 'application/json'}, method='POST')
            trace_record('request_origin_created', request_uid=request_uid)
            with urlopen(req, timeout=15) as resp:
                print(json.dumps(json.load(resp), ensure_ascii=False), flush=True)
        if i + 1 < a.listas:
            time.sleep(a.intervalo)


if __name__ == '__main__':
    main()
