import os
import time
import re
import uuid
import requests
from dataclasses import dataclass, field

from experiment_trace import record as trace_record
import eventbus  # Barramento de eventos (Kafka) - substitui o polling


# ============================================================
# CONFIGURAÇÃO
# ============================================================

BASE_URL = 'http://127.0.0.1:8000'

# ------------------------------------------------------------
# TIMEOUTS (itens 6, 7 e 8 da análise de 20/08/2026)
# ------------------------------------------------------------
# O consumidor Kafka podia ficar bloqueado indefinidamente
# esperando uma transição que nunca chega (ex.: agente caiu,
# nunca recebeu a tarefa, ou ficou preso em outro estado). Dois
# limites separados, configuráveis por variável de ambiente:
#
#   DISPATCH_TIMEOUT   : tempo máximo entre a tarefa ficar 'new'
#                         e algum agente marcar 'busy'.
#   EXECUTION_TIMEOUT  : tempo máximo entre 'busy' e 'success'.
#
# Ao vencer, a tarefa é marcada como 'timeout' no servidor (em
# vez de ficar presa para sempre) e o plano é interrompido de
# forma explícita e diagnosticável, em vez de travar em silêncio.
# ------------------------------------------------------------
DISPATCH_TIMEOUT = float(os.environ.get('MAESTRO_DISPATCH_TIMEOUT', 60.0))
EXECUTION_TIMEOUT = float(os.environ.get('MAESTRO_EXECUTION_TIMEOUT', 60.0))

# Intervalo (ms) de "acordar e checar o timeout" do consumer de
# status. Não é polling REST - é apenas o intervalo com que o
# iterator do KafkaConsumer devolve o controle para o loop Python
# verificar se algum dos timeouts acima já venceu.
STATUS_CONSUMER_CHECK_INTERVAL_MS = 500

# ------------------------------------------------------------
# Pequenos tempos de sincronização já utilizados no experimento.
# ATENÇÃO: isto NÃO é polling. É apenas uma pausa fixa, de uma
# única vez, para dar tempo do servidor terminar de gravar em
# disco antes do próximo passo. Não há repetição/checagem em
# loop em nenhum destes pontos - por isso foram mantidos mesmo
# depois da migração para o modelo orientado a eventos.
# ------------------------------------------------------------
TASK_CREATION_SYNC_DELAY = 0.3
TASK_SUCCESS_SYNC_DELAY = 0.8
LIST_FINISH_SYNC_DELAY = 1.0
FINISHED_STATUS_SYNC_DELAY = 0.5

# Nomes de grupo consumidor Kafka. Usar um nome FIXO por processo
# garante que, se o actionmanager cair e subir de novo, ele retoma
# a leitura do ponto certo (offset commitado) em vez de recomeçar
# do zero ou de criar um grupo novo a cada execução.
CONSUMER_GROUP_ACTIONS = 'actionmanager-actions'
CONSUMER_GROUP_STATUS = 'actionmanager-status'

# Status que ENCERRAM a espera por uma tarefa. Qualquer outro
# valor de status (ex: 'busy') é tratado como intermediário: o
# actionmanager apenas registra e volta a aguardar o próximo
# evento, sem sleep e sem nova consulta.
TERMINAL_STATUSES = {"success", "error", "interruption"}


# ============================================================
# COMUNICAÇÃO REST
# ============================================================
# Igual a antes: toda troca de dado real com o servidor MAESTRO
# (criar tarefa, buscar agente, buscar conteúdo da lista de
# ações, etc.) continua acontecendo por aqui, via REST. O Kafka
# não carrega dado nenhum - ele só avisa QUANDO chamar o REST.
# ============================================================

def send_request(method, path, data=None):
    """
    Realiza uma requisição REST ao servidor MAESTRO.

    Não implementa retry automático, para não mascarar falhas
    reais de comunicação.
    """

    url = f"{BASE_URL}{path}"

    try:
        response = requests.request(
            method,
            url,
            json=data
        )

        response.raise_for_status()

        # Algumas respostas podem não possuir conteúdo JSON.
        if response.content:
            return response.json()

        return True

    except requests.RequestException as e:
        print(
            f"[ERRO REST] {method} {url}: {str(e)}"
        )

        return None

    except ValueError:
        print(
            f"[ERRO JSON] Resposta inválida recebida de "
            f"{method} {url}"
        )

        return None


# ============================================================
# CLIENTE / ACTION MANAGER
# ============================================================

@dataclass
class Client:

    host: str

    action_list: list = field(default_factory=list)
    current_action: list = field(default_factory=list)

    agent: str = "none"

    status: str = "free"

    action_list_count: int = 0

    # Identidade da tarefa/agente atualmente aguardados (itens 1-4
    # da análise). Preenchidos em process_action() e consultados em
    # wait_task_success() para filtrar explicitamente os eventos
    # Kafka que realmente pertencem a esta tarefa.
    current_task_uid: str = None
    current_agent_id: int = None


    # ========================================================
    # BUSCA O CONTEÚDO REAL DA NOVA LISTA (via REST)
    # ========================================================

    def fetch_action_list(self):
        """
        Chamado quando chega um evento Kafka 'new_action_list'
        no tópico maestro.actions.

        Busca o CONTEÚDO real da lista via REST (GET /actions),
        exatamente como o antigo update_action_list fazia. A
        única diferença é QUANDO isto roda: antes era dentro de
        um loop com sleep(1.0); agora roda uma única vez, no
        instante em que o evento chega.

        Retorna True se havia uma lista de ações de fato (e ela
        foi carregada em self.action_list), ou False se o evento
        não trouxe ações utilizáveis.
        """

        data = send_request(
            'GET',
            '/actions'
        )

        if not data or not (actions := data.get('addactions')):
            return False

        self.action_list_count += 1
        self.current_request_uid = data.get('request_uid')
        self.current_plan_uid = data.get('plan_uid')
        trace_record('plan_consumed',request_uid=self.current_request_uid,plan_uid=self.current_plan_uid,value=len(str(actions)))

        # IMPORTANTE: dividir usando re.IGNORECASE em vez de
        # .lower() na string inteira. O .lower() (herdado do
        # actionmanager.py original) corrompia qualquer texto
        # dentro dos parênteses - por exemplo, o conteúdo de
        # say("mobile", "Eric, assistance has arrived.") virava
        # "eric, assistance has arrived.", perdendo a caixa
        # original da mensagem e de qualquer parâmetro (nomes
        # próprios, texto falado, etc). Agora só a PALAVRA-CHAVE
        # da função (moveto/do/say) é reconhecida sem diferenciar
        # maiúsculas/minúsculas; tudo dentro dos parênteses
        # mantém a caixa exatamente como foi enviado.
        self.action_list = [
            command.strip()
            for command in re.split(
                r'(?=moveto\(|do\(|say\()',
                actions,
                flags=re.IGNORECASE
            )
            if command.strip()
        ]

        print(
            f"\n{'=' * 60}"
        )

        print(
            f"Lista de Ação {self.action_list_count}: "
            f"{self.action_list}"
        )

        print(
            f"{'=' * 60}\n"
        )

        return True


    # ========================================================
    # CRIAÇÃO DA TAREFA (via REST - inalterado)
    # ========================================================

    def process_action(self, command, task_id):
        """
        Converte uma ação recebida em uma tarefa do MAESTRO
        e envia para /taskactions com status inicial 'new'.
        """

        try:

            func_name, params_str = command.split('(', 1)

            # Só a palavra-chave da função é normalizada (minúscula) -
            # os parâmetros (params, abaixo) preservam a caixa
            # original enviada pelo planejador/LLM.
            func_name = func_name.strip().lower()

            params = [
                param.strip().strip('"')
                for param in params_str
                .strip(')')
                .split(',')
            ]

        except (ValueError, IndexError):

            print(
                f"[ERRO] Formato inválido da ação: {command}"
            )

            return False


        if not params:

            print(
                f"[ERRO] Ação sem parâmetros: {command}"
            )

            return False


        self.agent = params[0]

        self.current_action = [
            func_name
        ] + params[1:]


        # ----------------------------------------------------
        # Busca dados do agente
        # ----------------------------------------------------

        agent_data = send_request(
            'GET',
            f'/agents/{self.agent}'
        )


        if not agent_data:

            print(
                f"[ERRO] Não foi possível obter dados "
                f"do agente {self.agent}."
            )

            return False


        # ----------------------------------------------------
        # Cria tarefa
        # ----------------------------------------------------
        #
        # task_uid: identificador GLOBAL e ÚNICO desta tarefa em
        # todo o experimento (item 1 da análise). Diferente de
        # id_task (que reinicia a cada nova lista e por isso podia
        # colidir com o last_seen_task_id de um agente), task_uid
        # nunca se repete - é ele que passa a ser usado para
        # correlacionar eventos Kafka e PUT /taskactions/status
        # com esta tarefa específica.

        task_uid = str(uuid.uuid4())
        trace_record('task_dispatch_begin',request_uid=getattr(self,'current_request_uid',None),plan_uid=getattr(self,'current_plan_uid',None),task_uid=task_uid)

        id_agent = agent_data[0]['id']

        task = {

            'task_uid': task_uid,
            'request_uid': getattr(self,'current_request_uid',None),
            'plan_uid': getattr(self,'current_plan_uid',None),

            'id_task': task_id + 1,

            'id_agent': id_agent,

            'action': ', '.join(
                self.current_action
            ),

            'status': 'new'
        }


        print(
            f"[TASK] Criando tarefa {task['id_task']} | "
            f"task_uid={task_uid} | "
            f"Agente: {self.agent} (id={id_agent}) | "
            f"Ação: {task['action']}"
        )


        result = send_request(
            'POST',
            '/taskactions',
            {
                "taskactions": [task]
            }
        )


        if result is None:

            print(
                f"[ERRO] Falha ao criar tarefa "
                f"{task['id_task']}."
            )

            return False


        # Guarda a identidade da tarefa/agente que agora estamos
        # aguardando - usado por wait_task_success() para filtrar
        # explicitamente os eventos Kafka relevantes.
        self.current_task_uid = task_uid
        self.current_agent_id = id_agent


        # Mantido igual entre os experimentos.
        # Dá tempo para o servidor persistir created_at_server.
        time.sleep(
            TASK_CREATION_SYNC_DELAY
        )

        return True


    # ========================================================
    # ESPERA CONCLUSÃO DA TAREFA - ORIENTADA A EVENTOS (KAFKA)
    # ========================================================

    def wait_task_success(self, task_number, status_consumer):
        """
        Aguarda a conclusão da tarefa reagindo a eventos Kafka
        publicados pelo servidor sempre que alguém faz
        PUT /taskactions/status (tópico maestro.tasks.status).

        Isto substitui o antigo BACKOFF ADAPTATIVO LINEAR
        (sleep de 0.2s crescendo até 1.6s, com GET repetido a
        cada ciclo). Não existe polling REST aqui: o processo
        fica reagindo a mensagens do tópico Kafka, no instante
        exato em que o status muda de verdade no servidor.

        CORREÇÕES da análise de 20/08/2026:

          - (itens 2-4) Cada evento agora é filtrado explicitamente
            por task_uid. Um evento cujo task_uid não é o desta
            tarefa (ex.: 'success' atrasado de uma tarefa anterior,
            ou de outro agente) é IGNORADO em vez de ser aceito
            como se fosse a conclusão esperada.

          - (itens 6-7) Dois timeouts monitoram o andamento:
            DISPATCH_TIMEOUT entre 'new' e 'busy', e
            EXECUTION_TIMEOUT entre 'busy' e 'success'. Se
            vencerem, a tarefa é marcada 'timeout' no servidor e o
            plano é interrompido de forma explícita, em vez de
            ficar bloqueado para sempre.
        """

        task_uid_esperado = self.current_task_uid
        id_agent_esperado = self.current_agent_id

        print(
            f"[EVENTO] Aguardando conclusão da tarefa "
            f"{task_number} (task_uid={task_uid_esperado}) via "
            f"Kafka: maestro.tasks.status..."
        )

        fase = "dispatch"  # dispatch: aguardando 'busy' | execution: aguardando 'success'
        inicio_fase = time.time()

        while True:

            limite = (
                DISPATCH_TIMEOUT if fase == "dispatch" else EXECUTION_TIMEOUT
            )
            decorrido = time.time() - inicio_fase

            if decorrido > limite:

                print(
                    f"[TIMEOUT] Tarefa {task_number} "
                    f"(task_uid={task_uid_esperado}) excedeu "
                    f"{limite:.1f}s na fase '{fase}'."
                )

                self.status = "timeout"
                self.send_timeout_message(fase)

                return False

            # O 'for' abaixo usa o consumer_timeout_ms configurado
            # em eventbus.get_consumer() (ver main()): se nenhuma
            # mensagem chegar dentro desse intervalo, o iterator
            # simplesmente encerra (StopIteration) e o 'while'
            # externo volta a checar o timeout - nenhuma mensagem
            # é perdida, só se ganha um ponto de checagem periódico.
            for message in status_consumer:

                payload = message.value

                # Mesmo tratamento do tópico maestro.actions: o
                # evento de warm-up não pertence a nenhuma tarefa
                # real, então nem entra na checagem de
                # correlação - só polui o log sem essa distinção.
                if payload.get('event') == 'warmup':
                    continue

                evento_task_uid = payload.get('task_uid')
                evento_id_agent = payload.get('id_agent')
                status = payload.get('status')

                # ----------------------------------------
                # CORRELAÇÃO EXPLÍCITA (itens 2-4 da análise)
                # ----------------------------------------
                # Ignora qualquer evento que não seja
                # exatamente sobre a tarefa/agente que ESTE
                # processo está aguardando agora. Isso evita
                # que um 'success' atrasado de outra tarefa
                # libere o fluxo errado.
                if evento_task_uid != task_uid_esperado:
                    print(
                        f"[IGNORADO] Evento de status "
                        f"task_uid={evento_task_uid} não é a "
                        f"tarefa esperada ({task_uid_esperado})."
                    )
                    continue

                if (
                    id_agent_esperado is not None
                    and evento_id_agent is not None
                    and evento_id_agent != id_agent_esperado
                ):
                    print(
                        f"[IGNORADO] Evento de status "
                        f"id_agent={evento_id_agent} não bate "
                        f"com o agente esperado "
                        f"({id_agent_esperado})."
                    )
                    continue

                # ----------------------------------------
                # BUSY -> encerra a fase de dispatch
                # ----------------------------------------
                if status == "busy" and fase == "dispatch":

                    print(
                        f"[EVENTO] Tarefa {task_number} | "
                        f"'busy' confirmado - iniciando "
                        f"contagem de execution_timeout."
                    )

                    fase = "execution"
                    inicio_fase = time.time()
                    continue

                # ----------------------------------------
                # SUCESSO
                # ----------------------------------------
                if status == "success":

                    print(
                        f"[SUCESSO] Ação {task_number} "
                        f"(task_uid={task_uid_esperado}) "
                        f"concluída (evento recebido)."
                    )

                    # Mantém sincronização dos logs
                    time.sleep(
                        TASK_SUCCESS_SYNC_DELAY
                    )

                    return True

                # ----------------------------------------
                # ERRO / INTERRUPÇÃO
                # ----------------------------------------
                if status in ("error", "interruption"):

                    self.status = status

                    print(
                        f"[ERRO] Tarefa {task_number}: "
                        f"{status}"
                    )

                    self.send_error_message()

                    return False

                # ----------------------------------------
                # STATUS INTERMEDIÁRIO/INESPERADO - apenas
                # registra e continua aguardando o próximo
                # evento, sem sleep.
                # ----------------------------------------
                print(
                    f"[EVENTO] Tarefa {task_number} | "
                    f"status intermediário recebido: {status}"
                )

                continue

            # Fim do 'for' por consumer_timeout_ms (sem mensagem
            # nova) - volta ao 'while' para checar o timeout de
            # fase e, se ainda não venceu, continua escutando.


    # ========================================================
    # TRATAMENTO DE ERRO
    # ========================================================

    def send_error_message(self):

        task = {

            'task_uid': self.current_task_uid,

            'id_task': None,

            'id_agent': 1,

            'action': "replan",

            'status': (
                f'Error: {self.status}. '
                f'Ação: {self.current_action}'
            )
        }


        send_request(
            'POST',
            '/taskactions',
            {
                "taskactions": [task]
            }
        )


    # ========================================================
    # TRATAMENTO DE TIMEOUT (itens 6, 7 e 8 da análise)
    # ========================================================

    def send_timeout_message(self, fase):
        """
        Registra explicitamente que a tarefa atual venceu um dos
        timeouts (dispatch ou execution) sem resposta do agente
        esperado. Isso substitui o comportamento anterior de
        ficar bloqueado indefinidamente esperando uma transição
        que talvez nunca chegue (ex.: agente caiu, nunca recebeu
        a tarefa, ou travou em outro estado).
        """

        # Tenta marcar a tarefa atual como 'timeout' diretamente
        # no servidor, com a correlação completa (task_uid +
        # id_agent), para que ela não fique presa em 'busy'/'new'
        # indefinidamente no task.json.
        send_request(
            'PUT',
            '/taskactions/status',
            {
                "status": "timeout",
                "task_uid": self.current_task_uid,
                "id_agent": self.current_agent_id,
            }
        )

        # Também registra um pedido de replanejamento, no mesmo
        # padrão de send_error_message(), para que o histórico de
        # tarefas mostre POR QUE o plano foi interrompido.
        task = {

            'task_uid': self.current_task_uid,

            'id_task': None,

            'id_agent': 1,

            'action': "replan",

            'status': (
                f"Timeout na fase '{fase}'. "
                f"Agente esperado: {self.current_agent_id}. "
                f"Ação: {self.current_action}"
            )
        }

        send_request(
            'POST',
            '/taskactions',
            {
                "taskactions": [task]
            }
        )

        # EXTENSÃO - SOLICITAÇÕES: também registra este timeout como
        # uma solicitação de origem 'system_error' no tópico
        # eventbus.TOPIC_AGENT_REQUESTS. Diferente do 'replan' acima
        # (que é uma tarefa concreta já decidida por este próprio
        # actionmanager), esta solicitação fica disponível para
        # QUALQUER gerador de lista de tarefas (simulado ou externo)
        # que esteja consumindo o tópico decidir o que fazer com o
        # erro - por exemplo, montar uma lista de recuperação
        # diferente, ou apenas registrar para análise posterior.
        eventbus.publish_agent_request(
            origem='system_error',
            id_agent=self.current_agent_id,
            position=None,
            componente_origem='actionmanager.py/send_timeout_message',
            conteudo={
                'descricao': f"Timeout na fase '{fase}'.",
                'task_uid': self.current_task_uid,
                'id_agent_esperado': self.current_agent_id,
                'action': self.current_action,
            },
        )


    # ========================================================
    # LIMPA LISTA DE AÇÕES
    # ========================================================

    def send_empty_action_list(self):

        send_request(
            'POST',
            '/addactions',
            {
                "addactions": []
            }
        )


# ============================================================
# MAIN
# ============================================================

def main():

    client = Client(
        BASE_URL
    )


    if not eventbus.wait_for_broker():

        print(
            "[ERRO FATAL] Broker Kafka indisponível em "
            f"{eventbus.KAFKA_BOOTSTRAP_SERVERS}. "
            "Suba o Kafka (docker compose up -d) e tente "
            "novamente."
        )

        return {
            "message": "Kafka broker unavailable"
        }


    # ----------------------------------------------------------
    # Warm-up do Kafka (item 10 da análise): aquece os tópicos
    # ANTES de começar a processar tarefas de verdade, evitando
    # que a lentidão da primeira publicação em cada tópico (que
    # inclui a criação automática do tópico no broker) contamine
    # as métricas de dispatch/execução do experimento. Silencioso
    # por padrão - só imprime algo se o warm-up falhar.
    # ----------------------------------------------------------

    eventbus.warmup(verbose=False)


    # ----------------------------------------------------------
    # Consumidores de longa duração: criados uma única vez e
    # reaproveitados durante toda a execução do processo, em vez
    # de reabrir conexão a cada ciclo.
    # ----------------------------------------------------------

    actions_consumer = eventbus.get_consumer(
        [eventbus.TOPIC_ACTIONS],
        CONSUMER_GROUP_ACTIONS
    )

    # consumer_timeout_ms finito (em vez de -1/bloqueio
    # indefinido): permite que wait_task_success() acorde
    # periodicamente para checar DISPATCH_TIMEOUT/
    # EXECUTION_TIMEOUT mesmo quando nenhum evento novo chega
    # (itens 6 e 7 da análise).
    status_consumer = eventbus.get_consumer(
        [eventbus.TOPIC_TASKS_STATUS],
        CONSUMER_GROUP_STATUS,
        consumer_timeout_ms=STATUS_CONSUMER_CHECK_INTERVAL_MS,
    )

    print(
        "[MAESTRO] Tudo certo - conectado ao Kafka. "
        "Aguardando eventos (tópico: maestro.actions)...\n"
    )


    # ----------------------------------------------------------
    # LOOP PRINCIPAL - bloqueia no Kafka, nunca faz sleep aqui.
    # ----------------------------------------------------------

    for action_event in actions_consumer:

        # ------------------------------------------------------
        # Ignora o evento de warm-up (eventbus.warmup(), item 10
        # da análise). Ele existe só para aquecer o tópico/broker
        # antes do experimento real - não corresponde a uma lista
        # de ações de verdade, então não deve disparar um GET
        # /actions (isso geraria um 404 "falso" só porque
        # actions.json ainda está vazio nesse instante).
        # ------------------------------------------------------
        if action_event.value.get('event') == 'warmup':
            continue

        print(
            f"[EVENTO] Nova lista de ações sinalizada: "
            f"{action_event.value}"
        )


        # --------------------------------------------------
        # Busca o conteúdo real da lista via REST.
        # --------------------------------------------------

        if not client.fetch_action_list():

            # Evento chegou mas não havia ações de fato
            # (ex: lista foi esvaziada). Volta a aguardar o
            # próximo evento, sem sleep.

            continue


        # --------------------------------------------------
        # PROCESSA CADA AÇÃO DA LISTA
        # --------------------------------------------------
        #
        # CORREÇÃO: em vez de `return` (que encerrava main()
        # inteira e matava o actionmanager assim que UMA tarefa
        # falhasse ou estourasse o timeout), agora só a LISTA
        # ATUAL é abandonada. O processo continua vivo, limpa o
        # /addactions travado e volta a escutar por novas listas
        # normalmente - um agente lento/ausente não derruba mais
        # o gestor inteiro.

        lista_falhou = False

        for state, command in enumerate(
            client.action_list
        ):

            task_number = state + 1


            # ----------------------------------------------
            # Cria tarefa (REST)
            # ----------------------------------------------

            created = client.process_action(
                command,
                state
            )


            if not created:

                print(
                    f"[ERRO] Não foi possível criar "
                    f"a tarefa {task_number}. Abandonando "
                    f"esta lista (o gestor continua ativo)."
                )

                lista_falhou = True
                break


            # ----------------------------------------------
            # Aguarda conclusão via evento Kafka
            # ----------------------------------------------

            success = client.wait_task_success(
                task_number,
                status_consumer
            )


            if not success:

                print(
                    f"[ERRO] Tarefa {task_number} não foi "
                    f"concluída (erro ou timeout). Abandonando "
                    f"esta lista (o gestor continua ativo)."
                )

                lista_falhou = True
                break


        # ------------------------------------------------------
        # LISTA COM FALHA - limpa e volta a escutar, sem matar
        # o processo.
        # ------------------------------------------------------

        if lista_falhou:

            trace_record('plan_abandoned',request_uid=getattr(client,'current_request_uid',None),plan_uid=getattr(client,'current_plan_uid',None),reason='task_failure_or_timeout')
            client.send_empty_action_list()

            print(
                f"\nLista {client.action_list_count} "
                f"abandonada por falha.\n"
                "Aguardando próxima lista de ações "
                "(evento Kafka)...\n"
            )

            continue


        # ------------------------------------------------------
        # LISTA COMPLETA
        # ------------------------------------------------------

        print(
            "\nTodas as ações processadas. "
            "Finalizando lista..."
        )


        time.sleep(
            LIST_FINISH_SYNC_DELAY
        )


        # ------------------------------------------------------
        # MARCA PLANO COMO FINISHED (via REST)
        # ------------------------------------------------------

        send_request(
            'PUT',
            '/taskactions/status',
            {
                "status": "finished"
            }
        )


        time.sleep(
            FINISHED_STATUS_SYNC_DELAY
        )


        # ------------------------------------------------------
        # LIMPA LISTA RECEBIDA (via REST)
        # ------------------------------------------------------

        trace_record('plan_finished',request_uid=getattr(client,'current_request_uid',None),plan_uid=getattr(client,'current_plan_uid',None))
        client.send_empty_action_list()


        print(
            f"\nLista {client.action_list_count} "
            f"finalizada com sucesso."
        )

        print(
            "Aguardando próxima lista de ações "
            "(evento Kafka)...\n"
        )


# ============================================================
# EXECUÇÃO
# ============================================================

if __name__ == "__main__":
    main()
