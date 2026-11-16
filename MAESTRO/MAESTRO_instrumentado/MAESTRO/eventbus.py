"""
============================================================
BARRAMENTO DE EVENTOS - MAESTRO
============================================================

Este módulo centraliza o acesso ao Kafka usado para GOVERNAR
o fluxo de ações/tarefas do sistema (substitui o polling que
existia no actionmanager.py).

IMPORTANTE - o que o Kafka faz e o que NÃO faz aqui:

  - O Kafka é usado apenas como "campainha": ele avisa que
    algo mudou (nova lista de ações, novo status de tarefa,
    etc.). Ele NÃO carrega os dados definitivos (com a única
    exceção do pedido de status descrito abaixo, que já é
    pequeno o bastante para ser o próprio dado).

  - Os dados em si (listas de ação, status, tarefas) continuam
    sendo lidos e escritos via REST + arquivos em
    contextdatabase/, exatamente como antes. O servidor
    continua sendo a fonte da verdade.

  - Ou seja: Kafka decide O QUANDO reagir (evento), REST decide
    O QUE fazer (dado real). Isso elimina o polling com sleep.

EXTENSÃO - AGORA OS AGENTES EXTERNOS TAMBÉM USAM KAFKA:

  Além do servidor publicar e o actionmanager.py consumir
  (fluxo original), os próprios agentes (simuladores em
  simuladores/ e simuladores_2_robos/) passam a:

    1) CONSUMIR o tópico TOPIC_TASKS_CREATED para descobrir,
       em tempo real e sem polling, que existe uma tarefa nova
       destinada a eles (filtrando localmente por id_agent,
       já que o Kafka não filtra por conteúdo). Continuam
       usando REST (GET /taskactions) só para buscar o texto
       da ação no instante em que o evento chega - o mesmo
       padrão "Kafka avisa, REST entrega o dado" já usado pelo
       actionmanager.py.

    2) PUBLICAR no tópico TOPIC_AGENT_STATUS_REQUEST para
       reportar mudanças de status (busy/success/error/
       interruption/timeout), no lugar do antigo
       PUT /taskactions/status. O servidor roda um consumidor
       de background (ver server.py) que aplica EXATAMENTE a
       mesma função de validação/regras usadas pelo REST
       (definitions.updateStatusTask, com a mesma exigência de
       task_uid + id_agent) antes de gravar o novo status - ou
       seja, a regra de correlação é a mesma, só muda o
       transporte.

Se o broker Kafka estiver fora do ar, publish() nunca lança
exceção: ela loga o erro e retorna False, para não derrubar
as rotas REST do servidor.
============================================================
"""

import json
import os
import threading
import time
import uuid

from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError


# ============================================================
# CONFIGURAÇÃO
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = os.environ.get(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

# Tempo máximo (s) que uma chamada de publish() pode travar
# esperando confirmação do broker.
#
# 10s (e não 2-3s) porque a PRIMEIRA publicação em cada tópico
# precisa esperar o broker criar o tópico automaticamente
# (AUTO_CREATE_TOPICS_ENABLE) e propagar os metadados - isso é
# sensivelmente mais lento no Docker Desktop (Windows/WSL2) do
# que num Kafka nativo em Linux. Publicações seguintes no mesmo
# tópico são muito mais rápidas, já que os metadados ficam em
# cache no producer.
PRODUCER_FLUSH_TIMEOUT = 10


# ============================================================
# TÓPICOS
# ============================================================
# Um tópico por tipo de evento (granularidade fina), espelhando
# os arquivos/rotas que já existem em contextdatabase/actionmanager.

TOPIC_ACTIONS = "maestro.actions"              # nova lista de ações  (POST /addactions)
TOPIC_TASKS_CREATED = "maestro.tasks.created"  # nova tarefa criada    (POST /taskactions)
TOPIC_TASKS_STATUS = "maestro.tasks.status"    # status de tarefa mudou (PUT /taskactions/status)
TOPIC_REASONING = "maestro.reasoning"          # novo raciocínio        (POST /addreasoning)
TOPIC_DONE = "maestro.done"                    # tarefa concluída       (POST /doneactions)

# EXTENSÃO - sentido AGENTE -> SERVIDOR: os simuladores de agente
# publicam aqui em vez de fazer PUT /taskactions/status. O
# server.py roda um consumidor de background neste tópico (ver
# agent_status_kafka_listener() em server.py) que aplica a MESMA
# validação/regras do REST antes de gravar o status, e só então
# republica em TOPIC_TASKS_STATUS para o actionmanager.py (que
# não precisa saber se o status veio de um PUT ou de um evento).
TOPIC_AGENT_STATUS_REQUEST = "maestro.agents.status.request"

# EXTENSÃO - SOLICITAÇÕES (sentido diverso -> gerador de tarefas)
#
# Um "espaço" único (este tópico) onde qualquer origem pode publicar
# uma SOLICITAÇÃO - algo que ainda não é uma tarefa, mas que pode dar
# origem a uma. O gerador de lista de tarefas (simulado ou externo)
# consome este tópico como fonte de trabalho, em vez de (ou além de)
# gerar tarefas aleatórias.
#
# Quatro origens possíveis (campo 'origem' no payload):
#
#   1) "agent_output"       - saída padrão de um agente (robô/IoT):
#                              dado estruturado (leitura de sensor,
#                              visão, posição) ou fala/texto do
#                              próprio agente. Publicado DIRETO pelo
#                              agente via Kafka (mesmo padrão já
#                              usado para status), sem passar pelo
#                              REST.
#
#   2) "human_text"          - pessoa digitou um pedido.
#   3) "human_voice"         - pessoa falou um pedido (a transcrição
#                              já deve ter acontecido antes de
#                              publicar; o Kafka carrega o texto, não
#                              o áudio). Ambas são tratadas como
#                              linguagem natural (natural_language=
#                              True) e chegam via REST
#                              (POST /agentrequests), pois normalmente
#                              vêm de uma interface (app, Telegram,
#                              assistente de voz) que fala com o
#                              servidor por HTTP.
#
#   4) "system_scheduled"    - gerado pelo próprio servidor, por uma
#                              rotina agendada (ver job_solicitacao_
#                              agendada em server.py).
#   5) "system_error"        - gerado pelo próprio servidor/
#                              actionmanager quando algo dá errado
#                              (ex.: timeout de tarefa - ver
#                              send_timeout_message em
#                              actionmanager.py).
#
# Formato do payload (igual para todas as origens):
#   {
#     "event": "agent_request",
#     "request_uid": "<uuid>",       # identifica esta solicitação
#     "origem": "agent_output" | "human_text" | "human_voice" |
#                "system_scheduled" | "system_error",
#     "id_agent": <int|None>,        # quem fez a solicitação
#                                     # (None quando não se aplica
#                                     # ou não foi possível
#                                     # identificar - ver
#                                     # nome_informado abaixo)
#     "nome_informado": <str|None>,  # nome dito pela própria pessoa
#                                     # (ex.: "Felipe"), usado para
#                                     # tentar resolver id_agent
#                                     # quando não há login (ver
#                                     # definitions.resolverAgente
#                                     # PorNome()). Só se aplica a
#                                     # origem human_text/human_voice.
#     "position": {                  # posição de quem solicitou
#         "pose": [x, y, z] | None,  # mesmo formato de agents.json
#         "current_room": "<str>" | None,
#     } | None,
#     "canal": "rest" | "kafka_direct" | "kafka_relay",
#                                     # por onde a solicitação
#                                     # ENTROU (distinto de quem ela
#                                     # É - ver CANAIS_VALIDOS
#                                     # abaixo para o detalhe de
#                                     # cada valor)
#     "relayed_by_agent": <int|None>,
#                                     # id do robô/IoT que
#                                     # retransmitiu um pedido
#                                     # humano (canal='kafka_relay').
#                                     # None nos demais casos.
#     "relayed_by_agent_label": <str|None>,
#                                     # nome legível do dispositivo-
#                                     # ponte (ex.: "R2 Kinova (braço
#                                     # robótico fixo)") - evita
#                                     # precisar consultar agents.json
#                                     # só para saber qual dispositivo
#                                     # ouviu o pedido. None quando
#                                     # canal != 'kafka_relay'.
#     "componente_origem": <str|None>,
#                                     # QUAL PARTE DO SOFTWARE gerou
#                                     # o evento (não confundir com
#                                     # id_agent, que é sobre agentes
#                                     # cadastrados em agents.json).
#                                     # Usado principalmente em
#                                     # system_scheduled/system_error,
#                                     # onde id_agent é None mas ainda
#                                     # assim veio de algum lugar no
#                                     # código - ex.:
#                                     # "server.py/job_solicitacao_
#                                     # agendada".
#     "natural_language": bool,      # True para human_text/human_voice
#     "conteudo": {...},             # livre, depende da origem
#     "created_at": <timestamp>,
#   }
TOPIC_AGENT_REQUESTS = "maestro.agent.requests"

ALL_TOPICS = [
    TOPIC_ACTIONS,
    TOPIC_TASKS_CREATED,
    TOPIC_TASKS_STATUS,
    TOPIC_REASONING,
    TOPIC_DONE,
    TOPIC_AGENT_STATUS_REQUEST,
    TOPIC_AGENT_REQUESTS,
]


# ============================================================
# PRODUTOR (usado pelo server.py)
# ============================================================

_producer = None
_producer_lock = threading.Lock()


def get_producer():
    """
    Retorna um KafkaProducer singleton (uma conexão reaproveitada
    entre requisições, em vez de abrir uma conexão nova a cada
    publicação).
    """

    global _producer

    if _producer is None:
        with _producer_lock:
            if _producer is None:
                _producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    key_serializer=lambda k: k.encode("utf-8") if k else None,
                    linger_ms=10,
                    retries=5,
                    request_timeout_ms=10000,
                    # Evita que o construtor trave tentando descobrir a
                    # versão do broker via conexão real. Fixar a versão
                    # torna a falha (broker fora do ar) rápida em vez
                    # de travar as rotas REST do Flask.
                    api_version=(2, 8, 0),
                    max_block_ms=10000,
                )

    return _producer


def publish(topic, payload, key=None, verbose=True):
    """
    Publica um evento no Kafka.

    payload: dict pequeno, apenas um SINAL de que algo mudou.
             Ex: {"event": "new_action_list", "count": 3}

    verbose: se False, omite o log de sucesso ("Evento
             publicado em..."). Usado pelo warm-up silencioso
             (eventbus.warmup(verbose=False)) para não poluir o
             terminal com uma linha por tópico aquecido. Falhas
             continuam sendo sempre impressas, independente
             deste parâmetro.

    Nunca levanta exceção — em caso de falha (broker fora do
    ar, timeout, etc.) apenas loga e retorna False. As rotas
    REST do server.py continuam funcionando normalmente mesmo
    sem o Kafka disponível; só volta a se comportar como
    polling manual nesse cenário de contingência.
    """

    try:
        producer = get_producer()
        if isinstance(payload, dict):
            payload.setdefault("event_id", str(uuid.uuid4()))
        from experiment_trace import record
        record("event_produce_attempt",event_id=payload.get("event_id") if isinstance(payload,dict) else None,request_uid=payload.get("request_uid") if isinstance(payload,dict) else None,topic=topic)
        future = producer.send(topic, value=payload, key=key)
        metadata = future.get(timeout=PRODUCER_FLUSH_TIMEOUT)
        record("event_produce_ack",event_id=payload.get("event_id") if isinstance(payload,dict) else None,request_uid=payload.get("request_uid") if isinstance(payload,dict) else None,topic=topic,offset=metadata.offset)

        if verbose:
            print(f"[KAFKA] Evento publicado em '{topic}': {payload}")

        return True

    except KafkaError as e:
        from experiment_trace import record
        record("event_produce_failed",topic=topic,reason=str(e))
        print(f"[KAFKA] Falha ao publicar em '{topic}': {e}")
        return False

    except Exception as e:
        print(f"[KAFKA] Erro inesperado ao publicar em '{topic}': {e}")
        return False


# ============================================================
# SOLICITAÇÕES (agent requests) - construção compartilhada
# ============================================================
# Usada por server.py (origens human_text/human_voice/system_*) e
# por actionmanager.py (origem system_error, no timeout de tarefa).
# Os agentes standalone (robôs/IoT) NÃO importam este arquivo - eles
# reproduzem o mesmo formato de payload localmente (ver o método
# publicar_solicitacao() nos simuladores), para publicar direto no
# Kafka sem depender do resto do projeto.

ORIGENS_VALIDAS = (
    "agent_output",
    "human_text",
    "human_voice",
    "system_scheduled",
    "system_error",
)

# EXTENSÃO - CANAL DE ENTRADA (distinto de 'origem')
#
# 'origem' responde "de quem é o pedido". 'canal' responde "por onde
# ele entrou fisicamente" - a distinção importa porque um humano
# pode pedir algo A UM ROBÔ por voz, e é o ROBÔ quem publica no
# Kafka em nome da pessoa (retransmissão), não a própria pessoa.
#
#   "rest"         - entrou via POST /agentrequests (interface
#                     humana - app, Telegram, assistente de voz -
#                     falando HTTP com o servidor).
#   "kafka_direct"  - entrou via publicação direta no Kafka, e quem
#                     publicou é o PRÓPRIO sujeito da solicitação
#                     (ex.: agent_output - o robô relatando um dado
#                     seu; ou system_scheduled/system_error
#                     publicados pelo próprio servidor/
#                     actionmanager).
#   "kafka_relay"   - entrou via publicação direta no Kafka, mas
#                     quem publicou NÃO é o sujeito da solicitação -
#                     é um robô/IoT retransmitindo um pedido de uma
#                     PESSOA que falou com ele (ver
#                     relayed_by_agent abaixo e
#                     publicar_solicitacao_humana() nos
#                     simuladores).
CANAIS_VALIDOS = ("rest", "kafka_direct", "kafka_relay")


def build_agent_request(
    origem,
    id_agent=None,
    position=None,
    conteudo=None,
    nome_informado=None,
    canal=None,
    relayed_by_agent=None,
    relayed_by_agent_label=None,
    componente_origem=None,
    request_uid=None,
):
    """
    Monta o envelope padrão de uma solicitação. Não publica nada -
    só constrói o dict, para que quem chamar possa inspecionar o
    request_uid gerado antes (ou em vez) de publicar.

    nome_informado: nome dito pela própria pessoa (ex.: "Felipe"),
        usado para tentar resolver id_agent quando não há login/
        identificação estruturada. Ver
        definitions.resolverAgentePorNome().

    canal: ver CANAIS_VALIDOS acima. Se None, assume 'kafka_direct'
        (o caso mais comum de quem chama esta função diretamente -
        REST força canal='rest' explicitamente na própria rota).

    relayed_by_agent: id do robô/IoT que RETRANSMITIU o pedido de
        um humano (canal='kafka_relay'). None nos demais casos.

    relayed_by_agent_label: nome legível do dispositivo-ponte (ex.:
        "R2 Kinova (braço robótico fixo)"), para não precisar
        consultar database/agents.json só para saber qual
        dispositivo ouviu o pedido. Cada simulador já tem esse
        rótulo em AGENT_LABEL - é só repassar. None nos demais
        casos (canal != 'kafka_relay').

    componente_origem: identifica QUAL PARTE DO SOFTWARE gerou o
        evento - não confundir com id_agent (que é sobre agentes
        cadastrados em database/agents.json: humanos, robôs, IoT).
        Um evento system_scheduled/system_error não tem um agente
        de verdade por trás, mas ainda assim veio de algum lugar no
        código (ex.: "server.py/job_solicitacao_agendada",
        "actionmanager.py/send_timeout_message") - útil para saber,
        ao ver id_agent=None, ONDE procurar no código/log quem
        gerou aquilo. Opcional; None quando não se aplica (ex.:
        origens human_*/agent_output já são suficientemente
        identificadas por id_agent + canal).
    """
    if origem not in ORIGENS_VALIDAS:
        raise ValueError(
            f"origem inválida: {origem!r} (use uma de {ORIGENS_VALIDAS})"
        )

    canal = canal or "kafka_direct"
    if canal not in CANAIS_VALIDOS:
        raise ValueError(
            f"canal inválido: {canal!r} (use um de {CANAIS_VALIDOS})"
        )

    return {
        "event": "agent_request",
        "request_uid": request_uid or str(uuid.uuid4()),
        "origem": origem,
        "id_agent": id_agent,
        "nome_informado": nome_informado,
        "position": position,
        "canal": canal,
        "relayed_by_agent": relayed_by_agent,
        "relayed_by_agent_label": relayed_by_agent_label,
        "componente_origem": componente_origem,
        "natural_language": origem in ("human_text", "human_voice"),
        "conteudo": conteudo or {},
        "created_at": time.time(),
    }


def publish_agent_request(
    origem,
    id_agent=None,
    position=None,
    conteudo=None,
    nome_informado=None,
    canal=None,
    relayed_by_agent=None,
    relayed_by_agent_label=None,
    componente_origem=None,
    request_uid=None,
):
    """
    Constrói e publica uma solicitação em TOPIC_AGENT_REQUESTS.

    Retorna (payload, sucesso) - payload sempre é retornado (mesmo
    se a publicação falhar), para quem chamou poder logar o
    request_uid gerado independentemente do resultado.
    """
    payload = build_agent_request(
        origem=origem,
        id_agent=id_agent,
        position=position,
        conteudo=conteudo,
        nome_informado=nome_informado,
        canal=canal,
        relayed_by_agent=relayed_by_agent,
        relayed_by_agent_label=relayed_by_agent_label,
        componente_origem=componente_origem,
        request_uid=request_uid,
    )
    sucesso = publish(TOPIC_AGENT_REQUESTS, payload)
    return payload, sucesso


# ============================================================
# CONSUMIDOR (usado pelo actionmanager.py)
# ============================================================

def get_consumer(topics, group_id, auto_offset_reset="latest", consumer_timeout_ms=-1):
    """
    Cria um KafkaConsumer para os tópicos informados.

    group_id: identifica o "grupo consumidor". Use um nome fixo
              por processo (ex: 'actionmanager') para que, se o
              actionmanager reiniciar, ele não perca nem repita
              eventos indevidamente.

    auto_offset_reset='latest': ao subir pela primeira vez, o
              consumidor só recebe eventos NOVOS (não reprocessa
              histórico antigo) — comportamento equivalente ao
              polling anterior, que também só olhava o estado
              "agora".

    consumer_timeout_ms: -1 (padrão) bloqueia indefinidamente,
              igual a antes - use para consumidores que só
              precisam reagir quando algo chega (ex.: fila de
              novas listas de ações).

              Um valor finito (ex.: 500) faz o 'for message in
              consumer:' encerrar a cada N ms mesmo sem mensagem
              nova (levantando StopIteration), permitindo que o
              chamador verifique periodicamente algo como um
              dispatch_timeout/execution_timeout sem depender de
              polling manual com sleep - o loop 'for' é retomado
              a cada chamada, então não se perde nenhuma
              mensagem, só se ganha um ponto de checagem
              periódico.
    """

    return KafkaConsumer(
        *topics,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=True,
        consumer_timeout_ms=consumer_timeout_ms,
        # Mesmo motivo do KafkaProducer: sem fixar a versão, o
        # cliente tenta negociar automaticamente com o broker, o
        # que pode travar/estourar KafkaTimeoutError em alguns
        # ambientes (observado no Windows). Fixar evita a
        # negociação e conecta direto.
        api_version=(2, 8, 0),
        request_timeout_ms=10000,
        bootstrap_timeout_ms=10000,
    )


# ============================================================
# WARM-UP DO KAFKA (item 10 da análise)
# ============================================================

def warmup(topics=None, timeout=10.0, verbose=False):
    """
    Aquece o broker/tópicos ANTES de iniciar a coleta
    experimental de métricas.

    Motivo (ver análise, item 10 e 12): a PRIMEIRA publicação em
    cada tópico é sensivelmente mais lenta porque o broker
    precisa criar o tópico automaticamente e propagar metadados.
    Sem aquecimento, essa lentidão do primeiro evento contamina
    as métricas de latência do próprio experimento (fazendo o
    primeiro dispatch/execução parecerem mais lentos do que
    realmente são).

    Este warm-up publica e consome uma mensagem descartável em
    cada tópico usado pelo MAESTRO, garantindo que os tópicos já
    existam e que os metadados já estejam em cache no producer
    antes de o experimento "de verdade" começar.

    verbose: False (padrão) roda em silêncio - só imprime algo
             se o broker estiver inacessível. True imprime o
             passo a passo (usado por kafka_warmup.py quando
             rodado manualmente).

    Retorna True se o aquecimento foi concluído (mesmo que
    parcialmente), False se o broker estava inacessível.
    """

    if topics is None:
        topics = ALL_TOPICS

    if not wait_for_broker(retries=1, delay=0):
        print("[KAFKA] Warm-up abortado: broker indisponível.")
        return False

    if verbose:
        print(f"[KAFKA] Iniciando warm-up de {len(topics)} tópico(s)...")

    for topic in topics:
        publish(
            topic,
            {"event": "warmup", "topic": topic},
            key="warmup",
            verbose=verbose,
        )

    # Dá um tempo curto para os metadados se propagarem e os
    # tópicos ficarem prontos para consumo real.
    import time as _time
    _time.sleep(min(timeout, 3.0))

    if verbose:
        print("[KAFKA] Warm-up concluído.")
    return True


def wait_for_broker(retries=30, delay=1.0):
    """
    Espera o broker Kafka ficar disponível. Útil para o
    actionmanager.py aguardar o `docker compose up` terminar
    de subir antes de começar a consumir.
    """

    import time

    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                request_timeout_ms=2000,
                api_version=(2, 8, 0),
                max_block_ms=2000,
            )
            producer.close(timeout=1)
            return True
        except KafkaError:
            print(
                f"[KAFKA] Aguardando broker em "
                f"{KAFKA_BOOTSTRAP_SERVERS}... "
                f"({attempt}/{retries})"
            )
            time.sleep(delay)
        except Exception:
            print(
                f"[KAFKA] Aguardando broker em "
                f"{KAFKA_BOOTSTRAP_SERVERS}... "
                f"({attempt}/{retries})"
            )
            time.sleep(delay)

    return False
