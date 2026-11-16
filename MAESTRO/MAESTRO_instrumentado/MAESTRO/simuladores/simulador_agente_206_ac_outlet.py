# simulador_agente_206_ac_outlet.py
"""
============================================================
SIMULADOR STANDALONE - AGENTE 206 (IoT Atuador - Tomada/AC (living_room))
============================================================

ARQUIVO INDEPENDENTE: não importa nada de outros arquivos do
projeto (nem eventbus.py). Pode ser copiado sozinho para outra
máquina/pasta e executado direto - precisa de 'requests' e
'kafka-python' instalados (pip install requests kafka-python).

EXTENSÃO KAFKA (integração solicitada) - o agente agora:

    1) DESCOBRE que tem uma tarefa nova consumindo o tópico
       Kafka 'maestro.tasks.created' (o mesmo que o servidor já
       publica ao processar POST /taskactions), filtrando
       localmente pelo id_agent - sem fazer mais polling em
       GET /taskactions a cada 0.5s. Continua usando REST (uma
       única consulta pontual, não em loop) só para buscar o
       texto da ação no instante em que o evento chega - mesmo
       padrão "Kafka avisa, REST entrega o dado" que o
       actionmanager.py já usa do lado do servidor.

    2) REPORTA o progresso (busy -> success) publicando no
       tópico Kafka 'maestro.agents.status.request', em vez de
       fazer PUT /taskactions/status. O servidor roda um
       consumidor de background (agent_status_kafka_listener em
       server.py) que aplica EXATAMENTE a mesma validação/regras
       do REST (task_uid + id_agent obrigatórios) antes de
       gravar - a regra de correlação não mudou, só o transporte.

    3) PUBLICA SOLICITAÇÕES (método publicar_solicitacao) no
       tópico Kafka 'maestro.agent.requests' - saída padrão do
       agente (leitura de sensor, visão, fala), sempre com
       id_agent e posição. Diferente do status, uma solicitação
       não pertence a nenhuma tarefa em andamento: é um dado novo
       que PODE dar origem a uma tarefa, à critério de quem estiver
       consumindo esse tópico (o gerador de lista de tarefas).

    4) RETRANSMITE PEDIDOS HUMANOS (método
       publicar_solicitacao_humana) - quando uma PESSOA fala com
       este agente pedindo algo, ele publica a solicitação em nome
       dela (origem='human_voice', canal='kafka_relay',
       relayed_by_agent=este agente), não em nome próprio. Se a
       pessoa disser o nome dela, o servidor tenta resolver o
       id_agent correspondente automaticamente.

AGENTE: id 206 | IoT Atuador - Tomada/AC (living_room)

------------------------------------------------------------
ENDEREÇO DO SERVIDOR E DO KAFKA
------------------------------------------------------------
Por padrão aponta para http://127.0.0.1:8000 (REST) e
localhost:9092 (Kafka) - útil para testar tudo na sua própria
máquina. Ao mover este arquivo para outra máquina, use as
opções abaixo para apontar para os endereços reais, sem
precisar editar o código:

Uso (mesma máquina do servidor/Kafka):
    python simulador_agente_206_ac_outlet.py

Uso (máquina diferente):
    python simulador_agente_206_ac_outlet.py \\
        --server http://IP_DO_SERVIDOR:8000 \\
        --kafka IP_DO_SERVIDOR:9092
    # ou:
    export MAESTRO_SERVER_URL=http://IP_DO_SERVIDOR:8000
    export MAESTRO_KAFKA_BOOTSTRAP_SERVERS=IP_DO_SERVIDOR:9092
    python simulador_agente_206_ac_outlet.py

Se quiser travar os endereços direto no código, edite
DEFAULT_BASE_URL e DEFAULT_KAFKA_BOOTSTRAP logo abaixo.

------------------------------------------------------------
SIMULAR UM EVENTO AVULSO (para o gerador externo pegar)
------------------------------------------------------------
Além do modo normal (run(), que fica esperando tarefas), dá para
publicar UMA solicitação isolada e sair, sem precisar rodar o
fluxo completo de tarefa - útil para testar rapidamente se um
gerador de tarefas externo está consumindo o tópico
'maestro.agent.requests' corretamente.

Solicitação em nome do próprio agente (origem='agent_output'):
    python simulador_agente_206_ac_outlet.py --simular-solicitacao "bateria em 15%"

Solicitação retransmitindo um pedido humano (origem='human_voice',
canal='kafka_relay' - simula alguém falando com o robô):
    python simulador_agente_206_ac_outlet.py --simular-pedido-humano "estou com fome" --nome Felipe

Os dois aceitam --server/--kafka normalmente, e publicam e saem -
não entram no loop de espera por tarefas.
"""

import json
import os
import sys
import time
import uuid

import requests

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

# ============================================================
# CONFIGURAÇÃO DESTE AGENTE
# ============================================================

AGENT_ID = 206
AGENT_LABEL = "IoT Atuador - Tomada/AC (living_room)"
PICKUP_DELAY = 0.3     # tempo para "perceber" a tarefa nova
EXECUTION_DELAY = 0.8  # tempo simulando a execução real da ação

# EXTENSÃO - SOLICITAÇÕES: posição deste agente, enviada em toda
# solicitação publicada via publicar_solicitacao(). Preencha com a
# leitura real de localização do robô/dispositivo (mesmo formato
# usado em database/agents.json). Deixe None se este agente não
# tiver noção de posição (ex.: um atuador fixo simples).
AGENT_POSITION = {
    "pose": None,           # ex.: [x, y, z]
    "current_room": None,   # ex.: "kitchen", "living_room"
}

# Edite estas linhas para travar os endereços direto no código, se
# preferir não usar --server/--kafka nem variáveis de ambiente.
DEFAULT_BASE_URL = "http://127.0.0.1:8000"
DEFAULT_KAFKA_BOOTSTRAP = "localhost:9092"

# Tópicos Kafka do MAESTRO (nomes espelhados de eventbus.py - este
# arquivo não importa eventbus.py de propósito, para continuar
# 100% independente/copiável).
TOPIC_TASKS_CREATED = "maestro.tasks.created"
TOPIC_AGENT_STATUS_REQUEST = "maestro.agents.status.request"
TOPIC_AGENT_REQUESTS = "maestro.agent.requests"

# Mesma versão fixa usada em eventbus.py: evita que o cliente tente
# negociar a versão do broker sozinho (o que pode travar em alguns
# ambientes, ex. Windows).
KAFKA_API_VERSION = (2, 8, 0)


# ============================================================
# RESOLUÇÃO DOS ENDEREÇOS (SERVIDOR REST E KAFKA)
# ============================================================

def _resolve_arg(flag, env_var, default):
    """
    Prioridade: --flag na linha de comando > variável de ambiente
    > default. Usado tanto para --server quanto para --kafka.
    """
    args = sys.argv[1:]

    for i, arg in enumerate(args):
        if arg == flag and i + 1 < len(args):
            return args[i + 1].rstrip("/")
        if arg.startswith(flag + "="):
            return arg.split("=", 1)[1].rstrip("/")

    return os.environ.get(env_var, default).rstrip("/")


def resolve_base_url():
    return _resolve_arg("--server", "MAESTRO_SERVER_URL", DEFAULT_BASE_URL)


def resolve_kafka_bootstrap():
    return _resolve_arg(
        "--kafka", "MAESTRO_KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_BOOTSTRAP
    )


def _resolve_text_arg(flag):
    """
    Mesma prioridade de _resolve_arg (--flag > nada), mas SEM o
    .rstrip("/") (que faz sentido para URLs, não para texto livre
    como o conteúdo de uma solicitação simulada). Retorna None se a
    flag não foi passada.
    """
    args = sys.argv[1:]

    for i, arg in enumerate(args):
        if arg == flag and i + 1 < len(args):
            return args[i + 1]
        if arg.startswith(flag + "="):
            return arg.split("=", 1)[1]

    return None


# ============================================================
# SIMULADOR
# ============================================================
#
# HISTÓRICO - CORREÇÕES da análise de 20/08/2026 (teste com Kafka
# e 5 agentes), mantidas nesta versão orientada a eventos:
#
#   - task_uid (não id_task) é quem identifica se uma tarefa já
#     foi vista, pois id_task reinicia a cada nova lista.
#   - Toda atualização de status envia task_uid e id_agent, para
#     que o servidor só aceite a mudança se ela corresponder
#     exatamente à tarefa que está esperando.

class AgentSimulator:

    def __init__(
        self,
        agent_id,
        agent_label,
        pickup_delay,
        execution_delay,
        base_url,
        kafka_bootstrap=None,
    ):
        self.agent_id = agent_id
        self.agent_label = agent_label
        self.pickup_delay = pickup_delay
        self.execution_delay = execution_delay
        self.base_url = base_url
        self.kafka_bootstrap = kafka_bootstrap or resolve_kafka_bootstrap()

        self.last_seen_task_uid = None
        # task_uid da tarefa que este agente está processando agora
        # (usado pelo set_status para sempre publicar a correlação
        # correta no tópico de status).
        self.current_task_uid = None

        self._producer = None

    def _log(self, mensagem):
        print(f"[AGENTE {self.agent_id} | {self.agent_label}] {mensagem}")

    # --------------------------------------------------------
    # CONEXÃO COM O BROKER
    # --------------------------------------------------------

    def _wait_for_broker(self, retries=30, delay=1.0):
        """
        Espera o broker Kafka ficar disponível, sem derrubar o
        processo. Mesma lógica usada em eventbus.wait_for_broker(),
        reproduzida aqui porque este arquivo é standalone.
        """
        for attempt in range(1, retries + 1):
            try:
                producer = KafkaProducer(
                    bootstrap_servers=self.kafka_bootstrap,
                    request_timeout_ms=2000,
                    api_version=KAFKA_API_VERSION,
                    max_block_ms=2000,
                )
                producer.close(timeout=1)
                return True
            except Exception:
                self._log(
                    f"Aguardando broker Kafka em {self.kafka_bootstrap}... "
                    f"({attempt}/{retries})"
                )
                time.sleep(delay)

        return False

    def _get_producer(self):
        if self._producer is None:
            self._producer = KafkaProducer(
                bootstrap_servers=self.kafka_bootstrap,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                linger_ms=10,
                retries=5,
                request_timeout_ms=10000,
                api_version=KAFKA_API_VERSION,
                max_block_ms=10000,
            )
        return self._producer

    # --------------------------------------------------------
    # REST - usado só pontualmente (nunca em loop de polling)
    # --------------------------------------------------------

    def _fetch_task_action_text(self, task_uid):
        """
        Busca o texto da ação da tarefa recém-sinalizada via
        Kafka. É uma ÚNICA consulta REST (não polling), disparada
        pelo evento - equivalente ao client.fetch_action_list()
        que o actionmanager.py já faz do lado do servidor.
        """
        try:
            r = requests.get(
                f"{self.base_url}/taskactions",
                params={"agent_id": self.agent_id},
                timeout=5,
            )
            if r.status_code == 200:
                task_data = r.json()
                for action in task_data.get("taskactions", []):
                    if action.get("task_uid") == task_uid:
                        return action.get("action")
        except requests.RequestException as e:
            self._log(f"Erro ao consultar texto da tarefa via REST: {e}")
        return None

    # --------------------------------------------------------
    # STATUS - publicado via Kafka (não mais PUT REST)
    # --------------------------------------------------------

    def set_status(self, status):
        """
        Publica o novo status no tópico TOPIC_AGENT_STATUS_REQUEST.
        O servidor valida (mesmas regras de sempre: task_uid +
        id_agent obrigatórios) e só então grava - ver
        aplicar_atualizacao_status() em server.py.
        """
        payload = {
            "event": "agent_status_request",
            "status": status,
            "task_uid": self.current_task_uid,
            "id_agent": self.agent_id,
        }
        try:
            producer = self._get_producer()
            future = producer.send(TOPIC_AGENT_STATUS_REQUEST, value=payload)
            future.get(timeout=10)
            self._log(
                f"[KAFKA] status -> {status} "
                f"(task_uid={self.current_task_uid}) publicado em "
                f"'{TOPIC_AGENT_STATUS_REQUEST}'."
            )
        except KafkaError as e:
            self._log(f"Falha ao publicar status via Kafka: {e}")
        except Exception as e:
            self._log(f"Erro inesperado ao publicar status: {e}")

    # --------------------------------------------------------
    # SOLICITAÇÕES (agent_output) - saída padrão do agente
    # --------------------------------------------------------
    #
    # EXTENSÃO - o agente agora também pode publicar SOLICITAÇÕES
    # (diferente de status: uma solicitação não pertence a nenhuma
    # tarefa em andamento, é um dado novo - leitura de sensor,
    # detecção de visão, fala do agente, etc. - que PODE dar origem
    # a uma tarefa nova). Vai para o tópico TOPIC_AGENT_REQUESTS,
    # com origem='agent_output', sempre identificando qual agente
    # fez a solicitação e (se disponível) sua posição. Quem decide
    # se e qual tarefa nasce dessa solicitação é o gerador de lista
    # de tarefas, consumindo esse mesmo tópico - não este agente.

    def publicar_solicitacao(self, conteudo, position=None):
        """
        Publica uma solicitação EM NOME DESTE PRÓPRIO AGENTE (dado
        seu: sensor, visão, fala) no tópico TOPIC_AGENT_REQUESTS.
        canal='kafka_direct' - quem publica é o próprio sujeito da
        solicitação. Para retransmitir um pedido de uma PESSOA que
        falou com este agente, use publicar_solicitacao_humana() em
        vez deste método.

        conteudo: dict livre com o dado em si. Exemplos:
            {"tipo": "visao", "objeto": "cup", "detectado": True}
            {"tipo": "fala", "texto": "bateria em 15%"}
            {"tipo": "conclusao_tarefa", "task_uid": ..., "acao": ...}

        position: opcional, sobrescreve AGENT_POSITION só para esta
        chamada - útil quando a posição muda a cada leitura (ex.:
        robô móvel reportando de onde fez a detecção).
        """
        payload = {
            "event": "agent_request",
            "request_uid": str(uuid.uuid4()),
            "origem": "agent_output",
            "id_agent": self.agent_id,
            "nome_informado": None,
            "position": position if position is not None else AGENT_POSITION,
            "canal": "kafka_direct",
            "relayed_by_agent": None,
            "natural_language": False,
            "conteudo": conteudo,
            "created_at": time.time(),
        }
        try:
            producer = self._get_producer()
            future = producer.send(TOPIC_AGENT_REQUESTS, value=payload)
            future.get(timeout=10)
            self._log(
                f"[KAFKA] solicitação publicada em "
                f"'{TOPIC_AGENT_REQUESTS}' "
                f"(request_uid={payload['request_uid']})."
            )
        except KafkaError as e:
            self._log(f"Falha ao publicar solicitação via Kafka: {e}")
        except Exception as e:
            self._log(f"Erro inesperado ao publicar solicitação: {e}")

    # --------------------------------------------------------
    # SOLICITAÇÕES HUMANAS RETRANSMITIDAS (canal='kafka_relay')
    # --------------------------------------------------------
    #
    # EXTENSÃO - variação adicional: uma PESSOA fala com este
    # agente (ex.: pede algo em voz alta perto do robô), e é o
    # ROBÔ quem publica no Kafka - mas o pedido continua sendo da
    # pessoa, não do robô. Por isso origem continua 'human_voice'
    # (quem fez o pedido), mas canal vira 'kafka_relay' e
    # relayed_by_agent identifica quem retransmitiu. A posição
    # informada, na falta de outra melhor, é a deste próprio
    # agente - já que a pessoa estava fisicamente junto dele no
    # momento da fala.

    def publicar_solicitacao_humana(
        self, texto, nome_informado=None, id_agent_pessoa=None, position=None
    ):
        """
        Retransmite um pedido HUMANO ouvido por este agente (voz)
        para o tópico TOPIC_AGENT_REQUESTS.

        texto: o que a pessoa pediu, em linguagem natural.
        nome_informado: nome que a pessoa disse de si mesma, se
            disse (ex.: "Felipe") - o servidor tenta resolver o
            id_agent correspondente automaticamente quando
            id_agent_pessoa não for informado.
        id_agent_pessoa: id da pessoa, se este agente já souber
            (ex.: reconhecimento facial/de voz) - pula o casamento
            por nome do lado do servidor.
        position: posição de quem pediu; se None, usa a posição
        deste próprio agente como aproximação.

        O payload já inclui relayed_by_agent=self.agent_id e
        relayed_by_agent_label=self.agent_label automaticamente -
        assim quem consome a solicitação sabe QUAL DISPOSITIVO fez
        a ponte sem precisar consultar database/agents.json.
        """
        payload = {
            "event": "agent_request",
            "request_uid": str(uuid.uuid4()),
            "origem": "human_voice",
            "id_agent": id_agent_pessoa,
            "nome_informado": nome_informado,
            "position": position if position is not None else AGENT_POSITION,
            "canal": "kafka_relay",
            "relayed_by_agent": self.agent_id,
            "relayed_by_agent_label": self.agent_label,
            "natural_language": True,
            "conteudo": {"texto": texto},
            "created_at": time.time(),
        }
        try:
            producer = self._get_producer()
            future = producer.send(TOPIC_AGENT_REQUESTS, value=payload)
            future.get(timeout=10)
            self._log(
                f"[KAFKA] solicitação humana retransmitida em "
                f"'{TOPIC_AGENT_REQUESTS}' "
                f"(request_uid={payload['request_uid']})."
            )
        except KafkaError as e:
            self._log(f"Falha ao retransmitir solicitação humana via Kafka: {e}")
        except Exception as e:
            self._log(f"Erro inesperado ao retransmitir solicitação humana: {e}")

    # --------------------------------------------------------
    # FLUXO DE UMA TAREFA
    # --------------------------------------------------------

    def _resolver_tarefa(self, task_uid, id_task, acao_texto):
        self._log(
            f"Nova tarefa detectada (evento Kafka): task_uid={task_uid} "
            f"| id_task={id_task} | ação={acao_texto}"
        )

        self.last_seen_task_uid = task_uid
        self.current_task_uid = task_uid

        time.sleep(self.pickup_delay)
        self.set_status("busy")

        time.sleep(self.execution_delay)
        self.set_status("success")

        # Exemplo de uso de publicar_solicitacao(): ao concluir a
        # tarefa, o agente também relata o que fez como uma
        # solicitação (mostra a nova capacidade funcionando de
        # ponta a ponta). Troque o conteúdo/condição por sua lógica
        # real - por exemplo, só publicar quando o sensor/câmera
        # detectar algo relevante durante a execução.
        self.publicar_solicitacao({
            "tipo": "conclusao_tarefa",
            "task_uid": task_uid,
            "acao": acao_texto,
        })

    # --------------------------------------------------------
    # LOOP PRINCIPAL - reage a eventos Kafka, sem polling REST
    # --------------------------------------------------------

    def run(self):
        self._log(
            f"Simulador iniciado. Servidor REST: {self.base_url} | "
            f"Kafka: {self.kafka_bootstrap} | "
            f"Observando tarefas via tópico '{TOPIC_TASKS_CREATED}' "
            "(sem polling)..."
        )

        while True:
            if not self._wait_for_broker():
                self._log("Broker Kafka indisponível, tentando novamente...")
                continue

            try:
                consumer = KafkaConsumer(
                    TOPIC_TASKS_CREATED,
                    bootstrap_servers=self.kafka_bootstrap,
                    group_id=f"agent-status-listener-{self.agent_id}",
                    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                    auto_offset_reset="latest",
                    enable_auto_commit=True,
                    consumer_timeout_ms=5000,
                    api_version=KAFKA_API_VERSION,
                    request_timeout_ms=10000,
                )

                self._log(
                    f"Conectado ao Kafka. Aguardando eventos em "
                    f"'{TOPIC_TASKS_CREATED}'..."
                )

                while True:
                    for message in consumer:
                        payload = message.value

                        if payload.get("event") == "warmup":
                            continue

                        if payload.get("id_agent") != self.agent_id:
                            # Tarefa é de outro agente - ignora.
                            continue

                        task_uid = payload.get("task_uid")

                        if task_uid is None or task_uid == self.last_seen_task_uid:
                            # Evento repetido/sem task_uid - ignora.
                            continue

                        id_task = payload.get("id_task")
                        acao_texto = self._fetch_task_action_text(task_uid)

                        self._resolver_tarefa(task_uid, id_task, acao_texto)

                    # Sai do 'for' a cada consumer_timeout_ms sem
                    # mensagem nova - só um ponto de checagem, nenhuma
                    # mensagem é perdida com isso.

            except Exception as e:
                self._log(
                    f"Conexão Kafka perdida ({e}). Tentando reconectar..."
                )
                time.sleep(2.0)


if __name__ == "__main__":
    servidor = resolve_base_url()
    kafka_bootstrap = resolve_kafka_bootstrap()

    simulador = AgentSimulator(
        agent_id=AGENT_ID,
        agent_label=AGENT_LABEL,
        pickup_delay=PICKUP_DELAY,
        execution_delay=EXECUTION_DELAY,
        base_url=servidor,
        kafka_bootstrap=kafka_bootstrap,
    )

    # --------------------------------------------------------
    # MODO "SIMULAR UM EVENTO AVULSO" - publica uma solicitação e
    # sai, sem entrar no loop normal de espera por tarefas. Útil
    # para testar rapidamente se um gerador de tarefas (simulado ou
    # externo) está consumindo 'maestro.agent.requests' de verdade.
    # --------------------------------------------------------
    texto_solicitacao = _resolve_text_arg("--simular-solicitacao")
    texto_pedido_humano = _resolve_text_arg("--simular-pedido-humano")

    if texto_solicitacao is not None:
        simulador._log(
            f"[SIMULAÇÃO] Publicando solicitação avulsa (origem=agent_output): "
            f"{texto_solicitacao!r}"
        )
        simulador.publicar_solicitacao({
            "tipo": "teste_manual",
            "texto": texto_solicitacao,
        })

    elif texto_pedido_humano is not None:
        nome_informado = _resolve_text_arg("--nome")
        simulador._log(
            f"[SIMULAÇÃO] Retransmitindo pedido humano avulso "
            f"(origem=human_voice, canal=kafka_relay): "
            f"{texto_pedido_humano!r} | nome={nome_informado}"
        )
        simulador.publicar_solicitacao_humana(
            texto_pedido_humano, nome_informado=nome_informado
        )

    else:
        # Modo normal: fica esperando tarefas indefinidamente.
        simulador.run()
