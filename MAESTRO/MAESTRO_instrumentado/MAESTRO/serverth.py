from experiment_trace import record as trace_record, resource_sampler
import signal
import sys
import time
import uuid
import subprocess
from flask import Flask, render_template, request, jsonify,json, Response, send_file
import threading
from threading import Thread
import actionmanager
import schedule   # type: ignore
import definitions # type: ignore
import os
import csv
from waitress import serve  # Importa o waitress para rodar o servidor (opção WSGI para windows)
import socket
import logger #Para apresentar com apoio de outro arquivo as ações do REST que acontecem
from server_metrics import init_server_metrics, start_timer, log_request, log_network_stability
import eventbus  # Barramento de eventos (Kafka) - avisa o actionmanager sem polling

app = Flask(__name__)
init_server_metrics()

@app.before_request
def before_request():
    start_timer()

@app.after_request
def after_request(response):
    # Registra estabilidade sem alterar ou repetir a requisição.
    log_network_stability(response)
    return log_request(response)
#APOIO SERVIDOR WSGI
app.config['SECRET_KEY'] = os.environ.get('SECRET_KEY', 'default_secret_key')
app.config['FLASK_ENV'] = os.environ.get('FLASK_ENV', 'production')
# Adiciona o middleware ao app
app.wsgi_app = logger.RequestLogger(app.wsgi_app)
################################ CRIAÇÃO ARQUIVOS DE CONTEXTO #####################################
#______________________________________ CONTEXTO AGENTES _________________________________________#
# def create_context_agents_file():
#     # Ler os dados do arquivo JSON dos agentes
#     script_dir = os.path.dirname(__file__)
#     agents_file_path = os.path.join(script_dir, 'database', 'agents.json')
#     with open(agents_file_path,'r') as file:
#         data = json.load(file)
#         agents_data = data.get('agents', [])  # Obter a lista de agentes
#     # Filtrar os campos necessários
#     filtered_agents = []
#     for agent in agents_data:
#         filtered_agent = {
#             'id': agent.get('id'),
#             'name': f"{agent.get('name').get('prefix')} {agent.get('name').get('first_name')} {agent.get('name').get('last_name')}",
#             'pose': agent.get('pose'),
#             'current_room': agent.get('current_room')
#         }
#         filtered_agents.append(filtered_agent)
#     # Escrever os dados filtrados no arquivo de texto dentro do diretório contextdatabase
#     script_dirs = os.path.dirname(__file__)
#     agents_file_paths = os.path.join(script_dirs, 'contextdatabase', 'contextagents.txt')
#     with open(agents_file_paths,'w') as file:
#         for agent in filtered_agents:
#             file.write(json.dumps(agent) + '\n')
# # Criar o arquivo de contexto dos agentes assim que o servidor for iniciado
# create_context_agents_file()
# #______________________________________ CONTEXTO OBJETOS _________________________________________#
# def create_context_objects_file():
#     # Ler os dados do arquivo JSON dos objetos
#     script_dir = os.path.dirname(__file__)
#     agents_file_path = os.path.join(script_dir, 'database', 'objects.json')
#     with open(agents_file_path,'r') as file:
#         data = json.load(file)
#         objects_data = data.get('objects', [])  # Obter a lista de objetos
#     # Filtrar os campos necessários
#     filtered_objects = []
#     for object in objects_data:
#         filtered_object = {
#             'id': object.get('id'),
#             'name': object.get('name'),
#             'pose': object.get('pose'),
#             'in_front_pose': object.get('in_front_pose'),
#             'on_top': object.get('on_top')
#         }
#         filtered_objects.append(filtered_object)
#     # Escrever os dados filtrados no arquivo de texto dentro do diretório contextdatabase
#     script_dirs = os.path.dirname(__file__)
#     agents_file_paths = os.path.join(script_dirs, 'contextdatabase', 'contextobjects.txt')
#     with open(agents_file_paths,'w') as file:
#         for object in filtered_objects:
#             file.write(json.dumps(object) + '\n')
# # Criar o arquivo de contexto dos agentes assim que o servidor for iniciado
# create_context_objects_file()
#________________________________CRIAR ARQUIVOS DE ATIVIDADES____________________________________#
def create_blank_files():
    print("Iniciando a criação de arquivos em branco...")
    
    # Caminho absoluto para o diretório
    script_dir = os.path.dirname(os.path.abspath(__file__))
    directory = os.path.join(script_dir, 'contextdatabase', 'actionmanager')
    
    # Verificar e criar o diretório se ele não existir
    if not os.path.exists(directory):
        try:
            os.makedirs(directory)
            print(f"Diretório criado: {directory}")
        except OSError as e:
            print(f"Erro ao criar diretório {directory}: {e}")
            return
    else:
        print(f"Diretório já existe: {directory}")
    
    # Lista de arquivos a serem criados
    blank_files = ['task.json', 'actions.json', 'done.txt', 'reasoning.json']
    
    # Criar ou sobrescrever os arquivos em branco
    for file_name in blank_files:
        file_path = os.path.join(directory, file_name)
        try:
            with open(file_path, 'w') as file:
                if file_name.endswith('.json'):
                    json.dump({}, file)  # Cria ou sobrescreve um JSON vazio
                else:
                    file.write('')  # Cria ou sobrescreve um arquivo de texto vazio
        except IOError as e:
            print(f"Erro ao criar ou sobrescrever arquivo {file_path}: {e}")

    # Listar os arquivos no diretório para verificar se foram criados
    print(f"Conteúdo do diretório '{directory}':")
    for root, dirs, files in os.walk(directory):
        for file in files:
            print(os.path.join(root, file))
# Chamar a função para criar os arquivos assim que o aplicativo Flask for criado
create_blank_files()
#__________________________________CRIAR ARQUIVOS DE BUFFER_______________________________________#
def create_buffer_files():
    def get_absolute_path(relative_path):
        script_dir = os.path.dirname(os.path.abspath(__file__))
        return os.path.join(script_dir, relative_path)

    directory = get_absolute_path('contextdatabase/buffer')
    if not os.path.exists(directory):
        os.makedirs(directory)
    
    buffer_files = ['message.txt', 'speak.json', 'vision.json', 'aruco.json', 'telegram.json']
    for file_name in buffer_files:
        file_path = os.path.join(directory, file_name)
        with open(file_path, 'w') as file:
            if file_name.endswith('.json'):
                json.dump({}, file)  # Cria um JSON vazio
            else:
                file.write('')  # Cria um arquivo de texto vazio

create_buffer_files()
#______________________________CRIAR ARQUIVOS DE PEFORMANCE______________________________________#
import os
import csv

def create_performance_infrastructure():
    # Garante o caminho absoluto da raiz onde o server.py está localizado
    script_dir = os.path.dirname(os.path.abspath(__file__))
    
    # 1. Cria a pasta 'performance' na raiz se não existir
    perf_dir = os.path.join(script_dir, 'performance')
    if not os.path.exists(perf_dir):
        os.makedirs(perf_dir)
        print(f"Diretório de performance criado em: {perf_dir}")

    # 2. Configuração dos arquivos de métricas (Nome e Cabeçalho)
    # Aqui tratamos apenas o que é análise de performance.
    # Todos os CSVs carregam 'experiment_id' (item 9/14 da análise
    # de 20/08/2026), para não misturar execuções diferentes no
    # mesmo arquivo sem como distingui-las depois.
    metrics_config = {
        'task_latency_log.csv': [
            'experiment_id', 'timestamp', 'task_uid', 'id_task', 'id_agent',
            'action', 'created_unix', 'start_unix', 'end_unix',
            'latency_dispatch', 'latency_exec'
        ],
        'system_throughput.csv': [
            'experiment_id', 'timestamp', 'tasks_completed',
            'errors_count', 'tasks_per_minute'
        ],
        'agent_resources.csv': [
            'experiment_id', 'timestamp', 'id_agent', 'battery_level',
            'cpu_usage_percent', 'ram_usage_mb'
        ],
        'navigation_metrics.csv': [
            'experiment_id', 'timestamp', 'id_task', 'id_agent', 'start_pose',
            'end_pose', 'distance_meters', 'avg_speed_ms'
        ],
        'network_stability.csv': [
            'experiment_id', 'timestamp', 'endpoint', 'method',
            'retry_count', 'status_code', 'error_message'
        ]
    }

    # 3. Criação física dos arquivos CSV (apenas se não existirem)
    for filename, header in metrics_config.items():
        file_path = os.path.join(perf_dir, filename)
        if not os.path.exists(file_path):
            with open(file_path, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(header)
            print(f"Arquivo de métrica inicializado: {filename}")

# Chamada obrigatória na inicialização do servidor
create_performance_infrastructure()
resource_sampler()

###################################################################################################
################### SOLICITAÇÕES AGENDADAS (origem='system_scheduled') ############################
# ------------------------------------------------------------------
# EXEMPLO/PONTO DE EXTENSÃO - substitua job_solicitacao_agendada()
# pela sua regra de negócio real (ex.: verificar bateria dos
# agentes, checar se algum objeto não é visto há muito tempo,
# lembrar de uma rotina em horário fixo, etc.). O que importa é que
# QUALQUER lógica agendada publique no mesmo lugar
# (eventbus.publish_agent_request), para que o gerador de lista de
# tarefas trate solicitações agendadas exatamente como as demais
# origens (agente, humano), sem caminho especial.
#
# Intervalo configurável por variável de ambiente, para não obrigar
# editar o código só para ajustar a frequência:
SCHEDULED_REQUEST_INTERVAL_SECONDS = int(
    os.environ.get('MAESTRO_SCHEDULED_REQUEST_INTERVAL_SECONDS', '300')
)


def job_solicitacao_agendada():
    """
    Placeholder de rotina agendada. Troque o conteúdo por uma
    verificação real do estado do sistema (ler agents.json,
    objects.json, métricas de performance/, etc.) e só publique
    quando a condição realmente indicar que uma tarefa pode ser
    necessária - publicar a cada execução sem checar nada geraria
    solicitações vazias sem sentido para o gerador de tarefas.
    """
    payload, sucesso = eventbus.publish_agent_request(
        origem='system_scheduled',
        id_agent=None,
        position=None,
        componente_origem='server.py/job_solicitacao_agendada',
        conteudo={
            'descricao': (
                'Verificação de rotina agendada (placeholder - '
                'substitua por uma regra de negócio real).'
            ),
        },
    )
    print(
        f"[SOLICITAÇÃO AGENDADA/{'PUBLICADA' if sucesso else 'FALHOU'}] "
        f"request_uid={payload['request_uid']}"
    )


schedule.every(SCHEDULED_REQUEST_INTERVAL_SECONDS).seconds.do(
    job_solicitacao_agendada
)


def run_scheduler():
    while True:
        schedule.run_pending()
        time.sleep(1)  # evita consumo excessivo de CPU


###################################################################################################
############################# ATUALIZA A BASE DE DADOS ESTÁTICA ###################################
# def get_absolute_path(relative_path):
#         script_dir = os.path.dirname(os.path.abspath(__file__))
#         return os.path.join(script_dir, relative_path)
# #_________________________________ ATUALIZA BASE DE AGENTES ______________________________________#
# def update_agents_from_context():
#     # Caminho absoluto para contextagents.txt
#     contextagents_path = get_absolute_path('contextdatabase/contextagents.txt')
#     with open(contextagents_path, 'r') as file:
#         for line in file:
#             agent_data = eval(line)  # Avaliar a linha como um dicionário Python
#             agent_id = agent_data.get('id')
#             if agent_id:
#                 # Caminho absoluto para agents.json
#                 agents_path = get_absolute_path('database/agents.json')
#                 with open(agents_path, 'r') as agents_file:
#                     agents_data = json.load(agents_file)

#                 # Procurar pelo agente com o ID correspondente e atualizar seus campos
#                 for agent in agents_data['agents']:
#                     if agent['id'] == agent_id:
#                         # Atualizar campos pose e current_room
#                         agent['pose'] = agent_data.get('pose', agent['pose'])
#                         agent['current_room'] = agent_data.get('current_room', agent['current_room'])
#                         break

#                 # Escrever os dados atualizados de volta no arquivo agents.json
#                 with open(agents_path, 'w') as agents_file:
#                     json.dump(agents_data, agents_file, indent=4)
# #_________________________________ ATUALIZA BASE DOS OBJETOS ______________________________________#
# def update_objects_from_context():
#     # Caminho absoluto para contextobjects.txt
#     contextobjects_path = get_absolute_path('contextdatabase/contextobjects.txt')
#     with open(contextobjects_path, 'r') as file:
#         for line in file:
#             object_data = eval(line)  # Avaliar a linha como um dicionário Python
#             object_id = object_data.get('id')
#             if object_id:
#                 # Caminho absoluto para objects.json
#                 objects_path = get_absolute_path('database/objects.json')
#                 with open(objects_path, 'r') as objects_file:
#                     objects_data = json.load(objects_file)

#                 # Procurar pelo objeto com o ID correspondente e atualizar seus campos
#                 for obj in objects_data['objects']:
#                     if obj['id'] == object_id:
#                         # Atualizar campos pose, in_front_pose, e on_top
#                         obj['pose'] = object_data.get('pose', obj['pose'])
#                         obj['in_front_pose'] = object_data.get('in_front_pose', obj['in_front_pose'])
#                         obj['on_top'] = object_data.get('on_top', obj['on_top'])
#                         break

#                 # Escrever os dados atualizados de volta no arquivo objects.json
#                 with open(objects_path, 'w') as objects_file:
#                     json.dump(objects_data, objects_file, indent=4)
# def job():
#     update_agents_from_context()
#     update_objects_from_context()

# # Agendar a execução da função a cada 60 segundos
# schedule.every(2).seconds.do(job)

# # Função para executar a tarefa agendada  
# def run_scheduler():
#     while True:
#         schedule.run_pending()
#         time.sleep(1)  # Adiciona um pequeno atraso para evitar consumo excessivo de CPU

# # Iniciar o agendador em uma thread separada
# scheduler_thread = threading.Thread(target=run_scheduler)
# scheduler_thread.start()

# # Adicionar um manipulador de sinal para interromper o loop de execução do agendador ao encerrar o servidor
# def signal_handler(sig, frame):
#     sys.exit(0)

# signal.signal(signal.SIGINT, signal_handler)
#______________________________________________INICIA ACTION MANAGER___________________________________________ 
#def start_actionmanager():
 #   actionmanager.main()  # Chama a função main do cliente action manager

#if __name__ == "__main__":
    # Inicia o cliente em uma nova thread
 #   client_thread = Thread(target=start_actionmanager)
  #  client_thread.start()
###################################################################################################
app.static_folder = 'static'  # Define o diretório de arquivos estáticos
app.template_folder = 'templates'  # Define o diretório de templates
############################### INICIO DAS ROTAS HTML ################################################## 
#PAGINA INCIAL -------------------------------------------------------------------------------------
@app.route('/', methods=['GET'])
def index():
    return render_template('index.html')
#DEMAIS PÁGINA------------------------------------------------------------------------------------
@app.route('/agentshtml')
def agents_page():
    return render_template('agents.html')

@app.route('/roomshtml')
def rooms_page():
    return render_template('rooms.html')

@app.route('/objectshtml')
def objects_page():
    return render_template('objects.html')

@app.route('/actionshtml')
def actions_page():
    return render_template('actions.html')

@app.route('/configurations')
def configurations_page():
    return render_template('configurations.html')
#### CONSULTA E ALTERAÇÃO DE DADOS NA PRÓPRIA PÁGINA HTML
@app.route('/control')
def control_html():
    return render_template('control.html')

###################################################################################################
################################## ROTAS COM OS AGENTES ###########################################
#_________________________________________ ROTAS GET ______________________________________________#
#CONSULTAR TODOS OS AGENTES------------------------------------------------------------------------
@app.route('/agents', methods=['GET'])
def get_agents():
    agents = definitions.getAllAgents()
    if agents:
        response = Response(response=json.dumps(agents, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'No agents found'}), 404
#CONSULTAR A POSE DE UM AGENTE--------------------------------------------------------------------
@app.route('/agents/<int:agent_id>/pose', methods=['GET'])
def get_agent_pose(agent_id):
    pose = definitions.getPose(agent_id)  # Atualizado para chamar getAgentPose

    if pose is not None:
        return json.dumps({'pose': {"x": pose[0], "y": pose[1], "th": pose[2]}}, indent=4), 200
    else:
        return json.dumps({'error': 'pose not found'}), 404
#CONSULTAR AGENTE PELO ID-------------------------------------------------------------------------------
@app.route('/agents/<int:agent_id>', methods=['GET'])
def get_agent_id(agent_id):
    agent = definitions.getAgentID(agent_id)
    if agent:
        response = Response(response=json.dumps(agent, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'agent not found'}), 404
#CONSULTAR AGENTE PELO ID DO TELEGRAM-------------------------------------------------------------------------
@app.route('/agents/telegram/<int:id_telegram>', methods=['GET'])
def get_agent_telegram(id_telegram):
    agent = definitions.getAgentTelegram(id_telegram)
    if agent:
        response = Response(response=json.dumps(agent, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'agent not found'}), 404
#CONSULTAR AGENTS QUEM TEM ID TELEGRAM CADASTRADO-------------------------------------------------------------
@app.route('/agents/telegram', methods=['GET'])
def get_agents_with_telegram():
    result = definitions.BuscarUsuarios()  # Chama a função da Parte 2
    return jsonify(result)  # Retorna os dados como JSON
#CONSULTAR SALA ATUAL DO AGENTE------------------------------------------------------------------
@app.route('/agents/<int:agent_id>/current_room', methods=['GET'])
def get_agent_room(agent_id):
    room = definitions.getRoom(agent_id)  # Atualizado para chamar getAgentRoom

    if room is not None:
        return json.dumps({'current_room': room}, indent=4), 200
    else:
        return json.dumps({'error': 'current_room not found'}), 404

#CONSULTAR NOME DO AGENTE-----------------------------------------------------------------------
@app.route('/agents/<int:agent_id>/name', methods=['GET'])
def get_agent_name(agent_id):
    name = definitions.getName(agent_id)
    if name:
        return json.dumps({'name': name}), 200
    else:
        return json.dumps({'error': 'name not found'}), 404
#CONSULTAR TIPO DO AGENTE-----------------------------------------------------------------------
@app.route('/agents/<int:agent_id>/type', methods=['GET'])
def get_agent_tipo(agent_id):
    tipo = definitions.getTipo(agent_id)
    if tipo:
        return json.dumps({'type': tipo}), 200
    else:
        return json.dumps({'error': 'type not found'}), 404
#CONSULTAR CAPACIDADE DO AGENTE-----------------------------------------------------------------
@app.route('/agents/<int:agent_id>/capacity', methods=['GET'])
def get_agent_capacity(agent_id):
    capacity = definitions.getCapacity(agent_id)
    if capacity:
        return json.dumps({'Capacity': capacity}), 200
    else:
        return json.dumps({'error': 'capacity not found'}), 404
#CONSULTAR TARGET LIST DO AGENTE-----------------------------------------------------------------
@app.route('/agents/<int:agent_id>/target_list', methods=['GET'])
def get_agent_target(agent_id):
    target = definitions.getTarget(agent_id)
    if target:
        return json.dumps({'Target_List': target}), 200
    else:
        return json.dumps({'error': 'target_list not found'}), 404
#CONSULTAR AGENTE PELO NOME-----------------------------------------------------------------------
@app.route('/agents/<string:agent_name>', methods=['GET'])
def get_agent_nameall(agent_name):
    agent = definitions.getAgentName(agent_name)
    if agent:
        response = Response(response=json.dumps(agent, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'agent not found'}), 404
#_________________________________________ ROTA PUT ______________________________________________#
#ATUALIZA CAMPOS DE AGENTES------------------------------------------------------------------------
#@app.route('/agents/<int:agent_id>', methods=['PUT'])
#def update_agent(agent_id):
#    data = request.json
 #   success, message = definitions.updateAgent(agent_id, data)
 #   if success:
 #       return json.dumps({'message': 'Agent updated successfully'}), 200
 #   else:
 #       if "Field not allowed" in message:
 #           return json.dumps({'error': 'Field not allowed or not existing'}), 400
 #       else:
  #          return json.dumps({'error': 'Agent not found'}), 404
#ATUALIZA POSE DO AGENTE------------------------------------------------------------------------
@app.route('/agents/<int:agent_id>/pose', methods=['PUT'])
def update_agent_pose(agent_id):
    data = request.json
    success = definitions.updateAgentPose(agent_id, data)
    
    if success:
        return json.dumps({'message': 'Agent updated successfully'}), 200
    else:
        return json.dumps({'error': 'Agent not found'}), 404
#ATUALIZA SALA ATUAL DO AGENTE------------------------------------------------------------------------
@app.route('/agents/<int:agent_id>/current_room', methods=['PUT'])
def update_agent_room(agent_id):
    data = request.json
    success = definitions.updateAgentRoom(agent_id, data)
    
    if success:
        return json.dumps({'message': 'Agent updated successfully'}), 200
    else:
        return json.dumps({'error': 'Agent not found'}), 404
#___________________________________________ ROTAS DELETE _________________________________________#
#EXCLUI AGENTE--------------------------------------------------------------------------------------
@app.route('/agents/<int:agent_id>', methods=['DELETE'])
def delete_agent(agent_id):
    success = definitions.deleteAgent(agent_id)
    if success:
        return json.dumps({'message': 'Agent deleted successfully'}), 200
    else:
        return json.dumps({'error': 'Agent not found'}), 404
#______________________________________________ROTAS POST_________________________________________#
@app.route('/agents/insertagents', methods=['POST'])
#INCLUI UM NOVO AGENTE------------------------------------------------------------------------------
def create_agent():
    if not request.is_json:
        return json.dumps({'error': 'Invalid JSON'}), 400

    agent_data = request.get_json()

    success, response = definitions.addAgent(agent_data)

    if success:
        return json.dumps(response), 201
    else:
        return json.dumps(response), 400
###################################################################################################
################################## ROTAS COM AS SALAS #############################################
#_________________________________________ ROTAS GET ______________________________________________#
#CONSULTAR TODAS AS SALAS---------------------------------------------------------------------------
@app.route('/rooms', methods=['GET'])
def get_rooms():
    rooms = definitions.getAllRooms()
    if rooms:
        response = Response(response=json.dumps(rooms, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'No rooms found'}), 404
#CONSULTAR SALA PELO NOME--------------------------------------------------------------------------
@app.route('/rooms/<string:room_name>', methods=['GET'])
def get_room_name(room_name):
    room = definitions.getRoomName(room_name)
    if room:
        response = Response(response=json.dumps(room, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'room not found'}), 404
#CONSULTAR AGENTES EM UMA SALA--------------------------------------------------------------------
@app.route('/rooms/<string:room_name>/agents', methods=['GET'])
def get_agents_sala(room_name):
    agents_in_room = definitions.getAgentsRoom(room_name)
    if agents_in_room:
        return json.dumps({'agent(s) in room ' + room_name: agents_in_room}), 200
    elif agents_in_room == [] and definitions.RoomExists(room_name):
        return json.dumps({"room": room_name, "status": 'empty'}), 202
    else:
        return json.dumps({'error': 'room ' + room_name + ' not found'}), 404
#CONSULTAR OBJETOS EM UMA SALA--------------------------------------------------------------------
@app.route('/rooms/<string:room_name>/objects', methods=['GET'])
def get_objects_sala(room_name):
    objects_in_room = definitions.getObjectsRoom(room_name)
    if objects_in_room:
        return json.dumps({'object(s) in room ' + room_name: objects_in_room}), 200
    elif objects_in_room == [] and definitions.RoomExists(room_name):
        return json.dumps({"room": room_name, "status": 'empty'}), 202
    else:
        return json.dumps({'error': 'room ' + room_name + ' not found'}), 404
#CONSULTAR CONEXÕES DA SALA----------------------------------------------------------------------
@app.route('/rooms/<string:room_name>/connections', methods=['GET'])
def get_room_connections(room_name):
    connections = definitions.getConnections(room_name)
    if connections:
        return json.dumps({'Connections': connections}), 200
    else:
        return json.dumps({'error': 'connections not found'}), 404
#CONSULTAR FRAME LOCAL DA SALA-------------------------------------------------------------------
@app.route('/rooms/<string:room_name>/local_frame', methods=['GET'])
def get_room_frame(room_name):
    frame = definitions.getFrame(room_name)
    if frame:
        return json.dumps({'Local_Frame': frame}), 200
    else:
        return json.dumps({'error': 'Local_Frame not found'}), 404
#CONSULTAR AREA DA SALA--------------------------------------------------------------------------
@app.route('/rooms/<string:room_name>/area', methods=['GET'])
def get_room_area(room_name):
    area = definitions.getArea(room_name)
    if area:
        return json.dumps({'Area': area}), 200
    else:
        return json.dumps({'error': 'area not found'}), 404
#CONSULTAR CENTROIDE DA SALA--------------------------------------------------------------------------
@app.route('/rooms/<string:room_name>/room_center', methods=['GET'])
def get_room_center(room_name):
    centro = definitions.getCentroide(room_name)
    if centro:
        return json.dumps({'room_center': centro}), 200
    else:
        return json.dumps({'error': 'room_center not found'}), 404
#CONSULTAR PORTAS DA SALA--------------------------------------------------------------------------
@app.route('/rooms/<string:room_name>/doors', methods=['GET'])
def get_room_doors(room_name):
    doors = definitions.getDoorsRoom(room_name)
    if doors:
        return json.dumps({'doors': doors}), 200
    else:
        return json.dumps({'error': 'doors not found'}), 404
#_________________________________________ ROTA PUT ______________________________________________#
#ATUALIZA CAMPOS DA SALA---------------------------------------------------------------------------
@app.route('/rooms/<string:room_name>', methods=['PUT'])
def update_room(room_name):
    content_length = request.headers.get('Content-Length', type=int)
    body = request.get_data(as_text=True)
    data = json.loads(body)

    success, message = definitions.updateRoom(room_name, data)
    if success:
        return json.dumps({'message': 'Room updated successfully'}), 200
    else:
        if "Field not allowed" in message:
            return json.dumps({'error': 'Field not allowed or not existing'}), 400
        else:
            return json.dumps({'error': 'Room not found'}), 404
################################## ROTAS COM OS OBJETOS ############################################
#_________________________________________ ROTAS GET ______________________________________________#
#CONSULTAR TODOS OS OBJETOS-------------------------------------------------------------------------
@app.route('/objects', methods=['GET'])
def get_objects():
    objects = definitions.getAllObjects()
    if objects:
        response = Response(response=json.dumps(objects, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'No objects found'}), 404
#CONSULTAR OBJETO PELO ID---------------------------------------------------------------------------
@app.route('/objects/<int:object_id>', methods=['GET'])
def get_object_id(object_id):
    object = definitions.getObject(object_id)
    if object:
        response = Response(response=json.dumps(object, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'object not found'}), 404
#CONSULTAR RESOURCES DO OBJETO-----------------------------------------------------------------
@app.route('/objects/<int:object_id>/resources', methods=['GET'])
def get_object_resources(object_id):
    resources = definitions.getResources(object_id)
    if resources:
        return json.dumps({'Resources': resources}), 200
    else:
        return json.dumps({'error': 'resources not found'}), 404
#CONSULTAR INTERAÇÕES DO OBJETO-----------------------------------------------------------------
@app.route('/objects/<int:object_id>/interactions', methods=['GET'])
def get_object_interactions(object_id):
    interactions = definitions.getInteractions(object_id)
    if interactions:
        return json.dumps({'Interactions': interactions}), 200
    else:
        return json.dumps({'error': 'interactions not found'}), 404
#CONSULTAR A POSE DE UM OBJETO--------------------------------------------------------------------
@app.route('/objects/<int:object_id>/pose', methods=['GET'])
def get_object_pose(object_id):
    # Chama a função que busca a pose do objeto com o ID fornecido
    pose = definitions.getPoseObject(object_id)
    
    # Verifica se a pose foi encontrada
    if pose:
        return json.dumps({'pose': {"x": pose[0], "y": pose[1], "th": pose[2]}}), 200
    else:
        return json.dumps({'error': 'pose not found'}), 404
#CONSULTAR A FRONT POSE DE UM OBJETO--------------------------------------------------------------------
@app.route('/objects/<int:object_id>/in_front_pose', methods=['GET'])
def get_object_front_pose(object_id):
    # Chama a função que busca a 'in_front_pose' do objeto com o ID fornecido
    pose = definitions.getFrontPoseObject(object_id)
    
    # Verifica se a pose foi encontrada
    if pose:
        return json.dumps({'in_front_pose': {"x": pose[0], "y": pose[1], "th": pose[2]}}), 200
    else:
        return json.dumps({'error': 'in_front_pose not found'}), 404

#CONSULTAR A FRONT POSE DE UM OBJETO POR NOME------------------------------------------------------------
@app.route('/objects/<string:object_name>/in_front_pose', methods=['GET'])     
def get_object_front_pose_name(object_name):
    # Chama a função que busca a 'in_front_pose' do objeto com o nome fornecido
    pose = definitions.getFrontPoseObjectName(object_name)
    
    # Verifica se a pose foi encontrada
    if pose:
        return json.dumps({'in_front_pose': {"x": pose[0], "y": pose[1], "th": pose[2]}}), 200
    else:
        return json.dumps({'error': 'in_front_pose not found'}), 404   
#CONSULTAR SE O OBJETO ESTÁ SOBRE ALGO--------------------------------------------------------------------
@app.route('/objects/<int:object_id>/on_top', methods=['GET'])
def get_object_on_top(object_id):
    # Chama a função que busca o objeto que está "em cima" do objeto com o ID fornecido
    ontop = definitions.getOntopObject(object_id)
    
    # Verifica se o valor "on top" foi encontrado
    if ontop is not None:
        return json.dumps({'on_top': ontop}), 200
    else:
        return json.dumps({'error': 'on_top not found'}), 404
#CONSULTAR OBJETO PELO NOME-----------------------------------------------------------------------
@app.route('/objects/<string:object_name>', methods=['GET'])
def get_object_nameall(object_name):
    object = definitions.getObjectName(object_name)
    if object:
        response = Response(response=json.dumps(object, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'object not found'}), 404
#CONSULTAR LOCAL PLACE DO OBJETO--------------------------------------------------------------------
@app.route('/objects/<int:object_id>/local_places', methods=['GET'])
def get_object_local_place(object_id):
    place = definitions.getPlaceObject(object_id)
    if place:
        return json.dumps({'local place': place}), 200
    else:
        return json.dumps({'error': 'local_place not found'}), 404 
#_________________________________________ ROTA PUT ______________________________________________#
#ATUALIZA CAMPOS DO OBJETO------------------------------------------------------------------------
@app.route('/objects/<int:object_id>', methods=['PUT'])
def update_object(object_id):
    content_length = request.headers.get('Content-Length', type=int)
    body = request.get_data(as_text=True)
    data = json.loads(body)

    success, message = definitions.updateObject(object_id, data)
    if success:
        return json.dumps({'message': 'Object updated successfully'}), 200
    else:
        if "Field not allowed" in message:
            return json.dumps({'error': 'Field not allowed or not existing'}), 400
        else:
            return json.dumps({'error': 'Object not found'}), 404
#ATUALIZA POSE DO OBJETO------------------------------------------------------------------------
@app.route('/objects/<int:object_id>/pose', methods=['PUT'])
def update_object_pose(object_id):
    # Verifica se o request contém dados JSON
    if not request.is_json:
        return json.dumps({'error': 'Invalid JSON format'}), 400
    
    # Pega os dados JSON enviados
    data = request.get_json()
    
    # Chama a função para atualizar a pose do objeto
    success = definitions.updateObjectPose(object_id, data)
    
    if success:
        return json.dumps({'message': 'Object updated successfully'}), 200
    else:
        return json.dumps({'error': 'Object not found or invalid pose data'}), 400
#ATUALIZA FRONT POSE DO OBJETO------------------------------------------------------------------------
@app.route('/objects/<int:object_id>/in_front_pose', methods=['PUT'])
def update_object_front_pose(object_id):
    # Verifica se o request contém dados JSON
    if not request.is_json:
        return json.dumps({'error': 'Invalid JSON format'}), 400
    
    # Pega os dados JSON enviados
    data = request.get_json()
    
    # Chama a função para atualizar o campo 'in_front_pose' do objeto
    success = definitions.updateObjectFrontPose(object_id, data)
    
    if success:
        return json.dumps({'message': 'Object in_front_pose updated successfully'}), 200
    else:
        return json.dumps({'error': 'Object not found or invalid data'}), 400
#ATUALIZA ON TOP DO OBJETO------------------------------------------------------------------------
@app.route('/objects/<int:object_id>/on_top', methods=['PUT'])
def update_object_on_top(object_id):
    # Verifica se o request contém dados JSON
    if not request.is_json:
        return json.dumps({'error': 'Invalid JSON format'}), 400
    
    # Pega os dados JSON enviados
    data = request.get_json()
    
    # Chama a função para atualizar o campo on_top do objeto
    success = definitions.updateObjectOntop(object_id, data)
    
    if success:
        return json.dumps({'message': 'Object on_top updated successfully'}), 200
    else:
        return json.dumps({'error': 'Object not found or invalid data'}), 400
#ATUALIZA O PLACE DO LOCAL PLACES------------------------------------------------------------
@app.route('/objects/<int:object_id>/local_places/place', methods=['PUT'])
def update_local_place(object_id):
    # Verifica se o request contém dados JSON
    if not request.is_json:
        return json.dumps({'error': 'Invalid JSON format'}), 400
    
    # Pega os dados JSON enviados
    data = request.get_json()
    new_place = data.get('place')
    
    # Chama a função para atualizar o local_place do objeto
    success = definitions.updateLocalPlace(object_id, new_place)
    
    if success:
        return json.dumps({'message': 'Local place updated successfully'}), 200
    else:
        return json.dumps({'error': 'Object not found or invalid place data'}), 400
#ATUALIZA OCUPAÇÕES DE LOCAL PLACES ------------------------------------------------------------
@app.route('/objects/<int:object_id>/local_places/occupied_by_id', methods=['PUT'])
def update_occupied_by(object_id):
    # Verifica se o request contém dados JSON
    if not request.is_json:
        return json.dumps({'error': 'Invalid JSON format'}), 400
    # Pega os dados JSON enviados
    data = request.get_json()
    occupied_by_id = data.get('occupied_by_id')
    
    # Chama a função para atualizar o occupied_by_id do objeto
    success = definitions.updateOccupiedBy(object_id, occupied_by_id)
    
    if success:
        return json.dumps({'message': 'Occupied by updated successfully'}), 200
    else:
        return json.dumps({'error': 'Object not found or invalid occupied_by_id data'}), 400
#ATUALIZA ALL LOCAL PLACES----------------------------------------------------------------------
@app.route('/objects/<int:object_id>/local_places', methods=['PUT'])
def update_local_places(object_id):
    # Verifica se o request contém dados JSON
    if not request.is_json:
        return json.dumps({'error': 'Invalid JSON format'}), 400
    
    # Pega os dados JSON enviados
    data = request.get_json()
    new_local_places = data.get('local_places')

    if not isinstance(new_local_places, list):
        return json.dumps({'error': 'Invalid local_places format, expected a list'}), 400
    
    # Chama a função para atualizar a lista de local_places do objeto
    success = definitions.updateObjectLocalPlaces(object_id, new_local_places)
    
    if success:
        return json.dumps({'message': 'Local places updated successfully'}), 200
    else:
        return json.dumps({'error': 'Object not found'}), 400

#_________________________________________ ROTAS POST ______________________________________________#
#INCLUI NOVO OBJETO---------------------------------------------------------------------------------
@app.route('/objects', methods=['POST'])
def new_object():
    content_length = request.headers.get('Content-Length', default=0)
    body = request.get_data(as_text=True)
    object_data = json.loads(body)
    # Call the function to add the object
    success, message = definitions.addObject(object_data)
    if success:
        return json.dumps(message), 200
    else:
        return json.dumps(message), 404
#___________________________________________ ROTAS DELETE _________________________________________#
#EXCLUI OBJETO-------------------------------------------------------------------------------------
@app.route('/objects/<int:object_id>', methods=['DELETE'])
def delete_object(object_id):
    success = definitions.deleteObject(object_id)
    if success:
        return json.dumps({'message': 'Object deleted successfully'}), 200
    else:
        return json.dumps({'error': 'Object not found'}), 404
################################### ROTAS COM OS MAPAS ############################################
#_________________________________________ ROTAS GET ______________________________________________#
#CONSULTAR TODOS OS AGENTES------------------------------------------------------------------------
@app.route('/maps', methods=['GET'])
def get_maps():
    maps = definitions.getMaps()
    if maps:
        response = Response(response=json.dumps(maps, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'No maps found'}), 404
#_________________________________________ ROTAS PUT ______________________________________________#
#REMOVE VISÃO MAPAS--------------------------------------------------------------------------------
@app.route('/maps/remove', methods=['PUT'])
def update_MapsRemove():
    data = request.json
    success= definitions.updateMapsRemove(data)
    if success:
        return json.dumps({'message': 'MAPS updated successfully'}), 200
    else:
            return json.dumps({'error': 'MAPS not found'}), 400
#ADD VISÃO MAPAS---------------------------------------------------------------------------------
@app.route('/maps/add', methods=['PUT'])
def update_MapsAdd():
    data = request.json
    success= definitions.updateMapsAdd(data)
    if success:
        return json.dumps({'message': 'MAPS updated successfully'}), 200
    else:
            return json.dumps({'error': 'MAPS not found'}), 400
###################################################################################################
################################# DEMAIS ROTAS ELEMENTOS ##########################################
#CONSULTAR TIPO DO ID---------------------------------------------------------------------------------------------------
@app.route('/search/<int:search_id>', methods=['GET'])
def search_id(search_id):
    search = definitions.getType(search_id)
    if search:
        return json.dumps(search), 200
    else:
        return json.dumps({'error': 'Type ID not found'}), 404
#CONSULTAR TYPE (AGENT, ROOM, OBJECT) BY NAME------------------------------------------------------------------------------
@app.route('/confirm/<string:confirm_name>', methods=['GET'])
def search_name(confirm_name):
    confirm = definitions.getTypeByName(confirm_name)
    if confirm:
        return jsonify({'type': confirm}), 200
    else:
        return jsonify({'error': 'Name not found'}), 404
#CONSULTAR TIPO DO ELEMENTO----------------------------------------------------------------------------------------------------
@app.route('/confirm/<int:confirm_id>', methods=['GET'])
def confirm_id(confirm_id):
    confirm = definitions.getConfirm(confirm_id)
    if confirm:
        return json.dumps(confirm), 200
    else:
        return json.dumps({'error': 'Element not found'}), 404
#ATUALIZA ELEMENTOS DE TIPOS DIFERENTES AO MESMO TEMPO----------------------------------------------
@app.route('/elements', methods=['PATCH'])
def update_elements():
    if request.path.startswith('/elements'):
        content_length = request.headers.get('Content-Length', type=int)
        body = request.get_data(as_text=True)
        update = json.loads(body)

        success, message = definitions.updateResources(update)
        if success:
            return json.dumps({'message': 'Element(s) updated successfully'}), 200
        else:
            if "Field not allowed" in message:
                return json.dumps({'error': 'Field not allowed or not existing'}), 400
            else:
                return json.dumps({'error': 'Element(s) not found'}), 404
###################################################################################################
################################## ROTAS GESTÃO DE ATIVIDADES ######################################
#CRIA A LISTA ATUAL DE ATIVIDADES------------------------------------------------------------------
@app.route('/addactions', methods=['POST'])
def add_list_actions():   
    data = request.json  # Obtém os dados enviados na solicitação POST
    # Verifica se foram fornecidos dados
    if not data:
        return json.dumps({'error': 'No data provided'}), 400

    def get_absolute_path(relative_path):
        script_dir = os.path.dirname(os.path.abspath(__file__))
        return os.path.join(script_dir, relative_path)

    # Caminho absoluto para o arquivo actions.json dentro da pasta contextdatabase
    file_path = get_absolute_path(os.path.join('contextdatabase/actionmanager', 'actions.json'))

    # Um plano ocupa o slot /addactions até a conclusão.
    if data.get('addactions'):
        data.setdefault('plan_uid', str(uuid.uuid4()))
        data.setdefault('request_uid', data['plan_uid'])
        trace_record('plan_received',request_uid=data['request_uid'],plan_uid=data['plan_uid'],value=str(data.get('addactions','').count(')')))
    # Escreve os dados no arquivo actions.json (sobrescrevendo o conteúdo existente)
    with open(file_path, 'w') as file:
        json.dump(data, file)

    # Avisa o actionmanager (via Kafka) que uma nova lista de ações
    # chegou. O actionmanager continua buscando o conteúdo real via
    # GET /actions (REST) - o evento é só o "toque de campainha" que
    # substitui o polling fixo de 1s.
    eventbus.publish(
        eventbus.TOPIC_ACTIONS,
        {
            'event': 'new_action_list',
            'has_actions': bool(data.get('addactions'))
        }
    )

    return json.dumps({'message': 'Data added to actions.json successfully'}), 200
#ELENCAÇÃO DAS TAREFAS------------------------------------------------------------------------------
# NOTA: esta era a rota /taskactions (POST) ativa. Existia uma segunda
# definição de '/taskactions' (POST) mais abaixo no arquivo
# (função save_taskactions), que fazia fsync + timestamp e nunca era
# executada, porque o Flask sempre usa a PRIMEIRA rota cadastrada para
# um mesmo (path, método). As duas foram unificadas aqui, mantendo o
# comportamento mais robusto (fsync + created_at_server + status
# default 'new').
@app.route('/taskactions', methods=['POST'])
def add_task_actions():
    data = request.json  # Obtém os dados enviados na solicitação POST

    # Verifica se foram fornecidos dados
    if not data:
        return json.dumps({'error': 'No data provided'}), 400

    agora = time.time()

    if 'taskactions' in data:
        for action in data['taskactions']:
            action['created_at_server'] = agora
            if 'status' not in action or action['status'] is None:
                action['status'] = 'new'

            # ------------------------------------------------
            # IDENTIFICADOR GLOBAL E ÚNICO DA TAREFA (item 1/5
            # da análise de 20/08/2026).
            #
            # id_task sozinho é reaproveitado a cada nova lista
            # (volta a contar de 1), o que colidia com o
            # last_seen_task_id dos simuladores e fazia uma
            # tarefa nova ser incorretamente ignorada por já
            # "parecer" a tarefa anterior. task_uid é gerado uma
            # única vez por tarefa em TODO o experimento
            # (uuid4), então nunca se repete - é ele (e não
            # id_task) que passa a ser usado para correlacionar
            # eventos Kafka e PUT /taskactions/status com a
            # tarefa certa.
            #
            # Se quem criou a tarefa já mandou um task_uid
            # (ex.: actionmanager.py), ele é respeitado; senão o
            # servidor gera um, garantindo que NENHUMA tarefa
            # fique sem identificador único.
            # ------------------------------------------------
            if not action.get('task_uid'):
                action['task_uid'] = str(uuid.uuid4())
            trace_record('task_created',request_uid=action.get('request_uid'),plan_uid=action.get('plan_uid'),task_uid=action.get('task_uid'),agent_id=action.get('id_agent'))

    base_dir = os.path.dirname(os.path.abspath(__file__))
    file_path = os.path.join(base_dir, "contextdatabase", "actionmanager", "task.json")

    try:
        os.makedirs(os.path.dirname(file_path), exist_ok=True)

        with open(file_path, "w") as file:
            json.dump(data, file, indent=4)
            # Garante que os dados fiquem fisicamente gravados em
            # disco antes de responder e antes de publicar o evento.
            file.flush()
            os.fsync(file.fileno())

        primeira_tarefa = (
            data['taskactions'][0] if data.get('taskactions') else {}
        )

        print(
            f"Tarefa salva e sincronizada no disco: {agora} | "
            f"task_uid={primeira_tarefa.get('task_uid')} | "
            f"id_task={primeira_tarefa.get('id_task')} | "
            f"id_agent={primeira_tarefa.get('id_agent')}"
        )

    except Exception as e:
        print(f"Erro crítico ao salvar: {e}")
        return jsonify({'error': str(e)}), 500

    # Avisa o actionmanager (via Kafka) que uma nova tarefa foi criada.
    # O dado real da tarefa continua sendo lido via REST
    # (GET /taskactions, /taskactions/status etc.), como antes.
    #
    # O evento agora carrega task_uid e id_agent além de id_task
    # (item 3 da análise), para que qualquer consumidor Kafka
    # possa se correlacionar exatamente com esta tarefa, sem
    # depender só de id_task (que se repete entre listas).
    eventbus.publish(
        eventbus.TOPIC_TASKS_CREATED,
        {
            'event': 'task_created',
            'task_uid': primeira_tarefa.get('task_uid'),
            'id_task': primeira_tarefa.get('id_task'),
            'id_agent': primeira_tarefa.get('id_agent'),
            'created_at_server': agora
        }
    )

    return jsonify({
        'message': 'Taskactions saved with physical sync',
        'task_uid': primeira_tarefa.get('task_uid'),
    }), 200

#CONFIRMAÇÃO DAS ATIVIDADES REALIZADAS--------------------------------------------------------------
@app.route('/doneactions', methods=['POST'])
def add_done_actions():
    content = request.data.decode('utf-8')  # Obtém o conteúdo do corpo da solicitação POST
    
    # Verifica se foi fornecido conteúdo
    if not content:
        return json.dumps({'error': 'No content provided'}), 400

    # Caminho para o arquivo done.txt dentro da pasta contextdatabase
    file_path = os.path.join('contextdatabase/actionmanager', 'done.txt')

    # Escreve o conteúdo no arquivo done.txt (sobrescrevendo o conteúdo existente)
    with open(file_path, 'w') as file:
        file.write(content)

    eventbus.publish(
        eventbus.TOPIC_DONE,
        {'event': 'action_done'}
    )

    return json.dumps({'message': 'Content added to done.txt successfully'}), 200
#CRIA A LISTA RACIOCÍNIO PARA GERAR AS ATIVIDADES------------------------------------------------------------------
@app.route('/addreasoning', methods=['POST'])
def add_list_reasoning():   
    data = request.json  # Obtém os dados enviados na solicitação POST
    # Verifica se foram fornecidos dados
    if not data:
        return json.dumps({'error': 'No data provided'}), 400

    def get_absolute_path(relative_path):
        script_dir = os.path.dirname(os.path.abspath(__file__))
        return os.path.join(script_dir, relative_path)

    # Caminho absoluto para o arquivo reasoning.json dentro da pasta contextdatabase
    file_path = get_absolute_path(os.path.join('contextdatabase/actionmanager', 'reasoning.json'))

    # Escreve os dados no arquivo reasoning.json (sobrescrevendo o conteúdo existente)
    with open(file_path, 'w') as file:
        json.dump(data, file)

    eventbus.publish(
        eventbus.TOPIC_REASONING,
        {'event': 'new_reasoning'}
    )

    return json.dumps({'message': 'Data added to reasoning.json successfully'}), 200
#_________________________________ROTAS GET INFO TAREFAS___________________________________________
#CONSULTA CÓDIGO DA TAREFA-------------------------------------------------------------------------
@app.route('/taskactions/id', methods=['GET'])
def get_id_task( ):
    action = definitions.getIdTask( )
    if action:
        response = Response(response=json.dumps(action, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'id task not found'}), 404
#CONSULTA AGENTE-----------------------------------------------------------------------------------
@app.route('/taskactions/agent', methods=['GET'])
def get_task_agent( ):
    agent = definitions.getTaskAgent( )
    if agent:
        response = Response(response=json.dumps(agent, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'agent not found'}), 404
#CONSULTA AÇÃO DA TAREFA---------------------------------------------------------------------------
@app.route('/taskactions/action', methods=['GET'])
def get_task_action( ):
    action = definitions.getTaskAction( )
    if action:
        response = Response(response=json.dumps(action, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'action not found'}), 404
#CONSULTA STATUS DA TAREFA-------------------------------------------------------------------------
@app.route('/taskactions/status', methods=['GET'])
def get_task_status( ):
    status = definitions.getTaskStatus( )
    if status:
        response = Response(response=json.dumps(status, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'status not found'}), 404
#CONSULTA TODAS AS INFORMAÇÕES DA TAREFA-----------------------------------------------------------
@app.route('/taskactions', methods=['GET'])
def get_task():
    # Log de correlação (item 8 da análise): qual agente consultou
    # e qual tarefa/status o servidor devolveu para ele. O
    # parâmetro ?agent_id=<id> é OPCIONAL e só serve para
    # diagnóstico - os simuladores o enviam, mas a rota continua
    # funcionando normalmente sem ele.
    agent_id_consultante = request.args.get('agent_id')

    task = definitions.getTask()
    if task:
        if agent_id_consultante is not None:
            primeira = (
                task.get('taskactions', [{}])[0]
                if task.get('taskactions') else {}
            )
            print(
                f"[GET /taskactions] consultado por agent_id="
                f"{agent_id_consultante} | tarefa atual: "
                f"task_uid={primeira.get('task_uid')} | "
                f"id_task={primeira.get('id_task')} | "
                f"id_agent={primeira.get('id_agent')} | "
                f"status={primeira.get('status')}"
            )
        response = Response(response=json.dumps(task, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'No task found'}), 404
#CONSULTAR TODA A LISTA DE TAREFAS-----------------------------------------------------------------
@app.route('/actions', methods=['GET'])
def get_actions():
    actions = definitions.getActions()
    if actions:
        response = Response(response=json.dumps(actions, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'No list actions found'}), 404
#CONSULTAR REALIZAÇÃO DAS TAREFAS------------------------------------------------------------------
@app.route('/doneactions', methods=['GET'])
def get_done_actions():
    doneactions = definitions.getDoneActions()
    if doneactions:
        return Response(doneactions, status=200, mimetype='text/plain')
    else:
        return Response('No done actions found', status=404, mimetype='text/plain')
#CONSULTAR O RACIOCÍONIO-----------------------------------------------------------------
@app.route('/reasoning', methods=['GET'])
def get_reasoning():
    reasoning = definitions.getReasoning()
    if reasoning:
        response = Response(response=json.dumps(reasoning, sort_keys=False), status=200, mimetype='application/json')
        return response
    else:
        return json.dumps({'error': 'No reasoning found'}), 404
#______________________________ROTAS PUT INFO TAREFAS______________________________________________
#PUT AGENTE DA TAREFA------------------------------------------------------------------------------
@app.route('/taskactions/agent', methods=['PUT'])
def update_agent_task():
    data = request.json
    success= definitions.updateAgentTask(data)
    if success:
        return json.dumps({'message': 'Agent updated successfully'}), 200
    else:
            return json.dumps({'error': 'Agent not found'}), 400
#PUT STATUS DA TAREFA------------------------------------------------------------------------------
# ------------------------------------------------------------------
# REGRA ÚNICA DE VALIDAÇÃO/GRAVAÇÃO DE STATUS (compartilhada)
# ------------------------------------------------------------------
# Extraída da antiga update_status_task() para que a MESMA validação
# e a MESMA gravação valham tanto para quem chega via REST
# (PUT /taskactions/status) quanto para quem chega via Kafka
# (tópico eventbus.TOPIC_AGENT_STATUS_REQUEST, ver
# agent_status_kafka_listener() logo abaixo). Isso é o que garante
# que os agentes, ao passarem a "se escrever nos tópicos", continuam
# seguindo exatamente as mesmas regras de antes (task_uid + id_agent
# obrigatórios, exceto para 'finished').
#
# origem: só usada para logging ('REST' ou 'KAFKA'), não afeta a
#         validação em si.
#
# Retorna (http_status, body_dict) para a rota REST devolver
# diretamente; o listener Kafka usa só o log e ignora o retorno.
def aplicar_atualizacao_status(data, origem='REST'):
    if not data:
        return 400, {'error': 'No data provided'}

    novo_status = data.get('status')
    task_uid = data.get('task_uid')
    id_agent = data.get('id_agent')
    id_task = data.get('id_task')

    # ----------------------------------------------------------
    # EXIGÊNCIA DE CORRELAÇÃO EXPLÍCITA (item 2 da análise)
    # ----------------------------------------------------------
    # 'finished' é emitido internamente pelo próprio
    # actionmanager.py ao fim de uma LISTA inteira (não de uma
    # tarefa específica), então não exige task_uid/id_agent.
    # Qualquer outro status (busy/success/error/interruption/
    # timeout) É UMA ATUALIZAÇÃO DE UMA TAREFA PONTUAL e por isso
    # PRECISA informar de qual tarefa e de qual agente se trata -
    # sem isso, o servidor não consegue mais garantir a quem esse
    # evento pertence. Essa exigência vale igualmente para um
    # agente que chegou via REST ou via Kafka.
    if novo_status != 'finished' and (not task_uid or id_agent is None):
        print(
            f"[REJEITADO/{origem}] atualização de status sem correlação "
            f"suficiente | status={novo_status} | task_uid={task_uid} | "
            f"id_agent={id_agent} | id_task={id_task}"
        )
        return 400, {
            'error': (
                "task_uid e id_agent são obrigatórios para atualizar "
                "o status de uma tarefa (exceto para 'finished')."
            )
        }

    # O timestamp de criação pertence ao POST /taskactions.
    # Aqui apenas atualizamos o estado (busy/success/error/
    # interruption/timeout/finished), e só se a tarefa referenciada
    # bater exatamente com a que está gravada no servidor.
    success, motivo = definitions.updateStatusTask(data)

    # Log de correlação (item 8 da análise): qual agente fez a
    # atualização, por qual via (REST/KAFKA), e se foi aceito ou
    # rejeitado, e por quê.
    print(
        f"[{'ACEITO' if success else 'REJEITADO'}/{origem}] "
        f"atualização de status | id_agent={id_agent} | "
        f"task_uid={task_uid} | id_task={id_task} | "
        f"status={novo_status} | motivo={motivo}"
    )

    if success:
        trace_record('status_accepted',task_uid=task_uid,agent_id=id_agent,status=novo_status)
        # Avisa o actionmanager (via Kafka) que o status da tarefa
        # mudou. Isto é o que substitui o polling do
        # GET /taskactions/status com backoff adaptativo: em vez de
        # o actionmanager perguntar de tempos em tempos, ele é
        # avisado no instante em que o status muda. Vale tanto para
        # atualizações que chegaram via REST quanto via Kafka - o
        # actionmanager não precisa saber por qual via o agente
        # reportou o status.
        #
        # O evento agora carrega task_uid e id_agent além do status
        # (item 3 da análise), para que o actionmanager consiga
        # filtrar explicitamente se este evento pertence à tarefa
        # que ele está de fato esperando, em vez de aceitar
        # qualquer 'success' que apareça.
        eventbus.publish(
            eventbus.TOPIC_TASKS_STATUS,
            {
                'event': 'status_changed',
                'status': novo_status,
                'task_uid': task_uid,
                'id_agent': id_agent,
                'id_task': id_task,
            }
        )
        return 200, {'message': 'Status updated successfully'}
    else:
        # Rejeitado por não corresponder à tarefa atual (evento
        # atrasado, id_agent errado, ou tarefa desconhecida) - não
        # publica evento nenhum, para não acordar o actionmanager
        # com uma correlação que não existe.
        trace_record('status_rejected',task_uid=task_uid,agent_id=id_agent,status=novo_status,reason=motivo)
        return 409, {'error': f'Status update rejected: {motivo}'}


@app.route('/taskactions/status', methods=['PUT'])
def update_status_task():
    data = request.json
    status_code, body = aplicar_atualizacao_status(data, origem='REST')
    return jsonify(body), status_code


# ------------------------------------------------------------------
# LISTENER KAFKA - PEDIDOS DE STATUS PUBLICADOS PELOS AGENTES
# ------------------------------------------------------------------
# Roda em background (thread daemon, iniciada mais abaixo) e
# consome eventbus.TOPIC_AGENT_STATUS_REQUEST. Cada mensagem é
# tratada pela MESMA função (aplicar_atualizacao_status) usada pela
# rota REST - ou seja, um agente que publica {"status": "busy",
# "task_uid": ..., "id_agent": ...} nesse tópico é validado e
# gravado exatamente como se tivesse feito
# PUT /taskactions/status com o mesmo corpo.
#
# Se o broker cair, o loop não derruba o servidor: ele apenas
# espera o broker voltar (wait_for_broker) e reconecta o consumer.
def agent_status_kafka_listener():
    print(
        "[KAFKA] Listener de status de agentes iniciado "
        f"(tópico: {eventbus.TOPIC_AGENT_STATUS_REQUEST})."
    )

    while True:
        if not eventbus.wait_for_broker(retries=30, delay=2.0):
            print(
                "[KAFKA] Listener de status de agentes: broker "
                "segue indisponível, tentando novamente..."
            )
            continue

        try:
            consumer = eventbus.get_consumer(
                [eventbus.TOPIC_AGENT_STATUS_REQUEST],
                group_id='server-agent-status-listener',
                auto_offset_reset='latest',
                consumer_timeout_ms=5000,
            )

            print(
                "[KAFKA] Listener de status de agentes conectado. "
                "Aguardando eventos..."
            )

            while True:
                for message in consumer:
                    payload = message.value

                    # Ignora o evento de warm-up (eventbus.warmup()),
                    # que não corresponde a uma tarefa de verdade.
                    if payload.get('event') == 'warmup':
                        continue

                    aplicar_atualizacao_status(payload, origem='KAFKA')

                # Sai do 'for' a cada consumer_timeout_ms sem
                # mensagem nova - volta ao 'while' só para manter o
                # loop vivo (nenhuma mensagem é perdida com isso).

        except Exception as e:
            print(
                "[KAFKA] Listener de status de agentes perdeu a "
                f"conexão ({e}). Tentando reconectar..."
            )
            time.sleep(2.0)
###################################################################################################
##################################### ROTAS CONTEÚDO BUFFER #######################################
#___________________________________ ROTAS GET BUFFER ____________________________________________#
#GET MESSAGE---------------------------------------------------------------------------------------
#@app.route('/message', methods=['GET'])
#def get_message():
 #   messagebuffer = definitions.getMessage()
  #  if messagebuffer:
   #     return Response(messagebuffer, status=200, mimetype='text/plain')
    #else:
     #   return Response('No message found', status=404, mimetype='text/plain')
#____________________________________ ROTAS POST BUFFER ___________________________________________#
#POST MESSAGE--------------------------------------------------------------------------------------
#@app.route('/message', methods=['POST'])
#def add_message():
 #   content = request.data.decode('utf-8')  # Obtém o conteúdo do corpo da solicitação POST
    
    # Verifica se foi fornecido conteúdo
  #  if not content:
   #     return json.dumps({'error': 'No content provided'}), 400

    # Caminho para o arquivo done.txt dentro da pasta contextdatabase
    #file_path = os.path.join('contextdatabase/buffer', 'message.txt')

    # Escreve o conteúdo no arquivo list.txt (sobrescrevendo o conteúdo existente)
    #with open(file_path, 'w') as file:
     #   file.write(content)

   # return json.dumps({'message': 'Content added to message.txt successfully'}), 200
#MENSAGEM FALA ROBO E CHATGPT------------------------------------------------------------------------------
#@app.route('/speak', methods=['POST'])
#def add_speak():
 #   data = request.json  # Obtém os dados enviados na solicitação POST
    
    # Verifica se foram fornecidos dados
  #  if not data:
   #     return json.dumps({'error': 'No data provided'}), 400

   # def get_absolute_path(relative_path):
    #    script_dir = os.path.dirname(os.path.abspath(__file__))
     #   return os.path.join(script_dir, relative_path)

    # Caminho absoluto para o arquivo task.json dentro da pasta contextdatabase
    #file_path = get_absolute_path(os.path.join('contextdatabase/buffer', 'speak.json'))

    # Escreve os dados no arquivo task.json (sobrescrevendo o conteúdo existente)
    #with open(file_path, 'w') as file:
     #   json.dump(data, file)

    #return json.dumps({'message': 'Data added to speak.json successfully'}), 200
#CONSULTA O SPEAK-----------------------------------------------------------
#@app.route('/speak', methods=['GET'])
#def get_speak():
 #   speak = definitions.getSpeak()
  #  if speak:
   #     response = Response(response=json.dumps(speak, sort_keys=False), status=200, mimetype='application/json')
    #    return response
    #else:
     #   return json.dumps({'error': 'No speak found'}), 404
#MENSAGEM FALA ROBO E CHATGPT------------------------------------------------------------------------------
#@app.route('/vision', methods=['POST'])
#def add_vision():
 #   data = request.json  # Obtém os dados enviados na solicitação POST
    
    # Verifica se foram fornecidos dados
  #  if not data:
   #     return json.dumps({'error': 'No data provided'}), 400

    #def get_absolute_path(relative_path):
     #   script_dir = os.path.dirname(os.path.abspath(__file__))
      #  return os.path.join(script_dir, relative_path)

    # Caminho absoluto para o arquivo task.json dentro da pasta contextdatabase
    #file_path = get_absolute_path(os.path.join('contextdatabase/buffer', 'vision.json'))

    # Escreve os dados no arquivo task.json (sobrescrevendo o conteúdo existente)
    #with open(file_path, 'w') as file:
     #   json.dump(data, file)

    #return json.dumps({'message': 'Data added to vision.json successfully'}), 200
#CONSULTA O VISION-----------------------------------------------------------
#@app.route('/vision', methods=['GET'])
#def get_vision():
#    vision = definitions.getVision()
 #   if vision:
  #      response = Response(response=json.dumps(vision, sort_keys=False), status=200, mimetype='application/json')
   #     return response
   # else:
    #    return json.dumps({'error': 'No vision found'}), 404
#VISION ARUCO------------------------------------------------------------------------------
#@app.route('/aruco', methods=['POST'])
#def add_aruco():
 #   data = request.json  # Obtém os dados enviados na solicitação POST
    
    # Verifica se foram fornecidos dados
  #  if not data:
    #    return json.dumps({'error': 'No data provided'}), 400

   # def get_absolute_path(relative_path):
    #    script_dir = os.path.dirname(os.path.abspath(__file__))
     #   return os.path.join(script_dir, relative_path)

    # Caminho absoluto para o arquivo aruco.json dentro da pasta contextdatabase
    #file_path = get_absolute_path(os.path.join('contextdatabase/buffer', 'aruco.json'))

    # Escreve os dados no arquivo aruco.json (sobrescrevendo o conteúdo existente)
    #with open(file_path, 'w') as file:
     #   json.dump(data, file)

    #return json.dumps({'message': 'Data added to aruco.json successfully'}), 200
#CONSULTA O VISION ARUCO-----------------------------------------------------------
#@app.route('/aruco', methods=['GET'])
#def get_aruco():
 #   aruco = definitions.getAruco()
  #  if aruco:
   #     response = Response(response=json.dumps(aruco, sort_keys=False), status=200, mimetype='application/json')
    #    return response
    #else:
     #   return json.dumps({'error': 'No vision  aruco found'}), 404
#POST CONTEUDO TELEGRAM------------------------------------------------------------------------------
#@app.route('/telegram', methods=['POST'])
#def add_telegram():
 #   data = request.json  # Obtém os dados enviados na solicitação POST
    
    # Verifica se foram fornecidos dados
  #  if not data:
   #     return json.dumps({'error': 'No data provided'}), 400

   # def get_absolute_path(relative_path):
    #    script_dir = os.path.dirname(os.path.abspath(__file__))
     #   return os.path.join(script_dir, relative_path)

    # Caminho absoluto para o arquivo telegram.json dentro da pasta contextdatabase
    #file_path = get_absolute_path(os.path.join('contextdatabase/buffer', 'telegram.json'))

    # Escreve os dados no arquivo aruco.json (sobrescrevendo o conteúdo existente)
    #with open(file_path, 'w', encoding='utf-8') as file:
     #   json.dump(data, file, ensure_ascii=False, indent=4)

    #return json.dumps({'message': 'Data added to telegram.json successfully'}), 200
#CONSULTA CONTEÚDO TELEGRAM-------------------------------------------------------------------
#@app.route('/telegram', methods=['GET'])
#def get_telegram():
    #telegram = definitions.getTelegram()
    #if telegram:
    #    response = Response(response=json.dumps(telegram, sort_keys=False), status=200, mimetype='application/json')
   #     return response
  #  else:
 #       return json.dumps({'error': 'No telegram found'}), 404
###################################################################################################
############################### SOLICITAÇÕES (agent requests) - Kafka ##############################
# ------------------------------------------------------------------
# POST /agentrequests
# ------------------------------------------------------------------
# Porta de entrada REST para solicitações que NÃO vêm diretamente de
# um agente robô/IoT via Kafka (esses publicam direto no tópico, ver
# eventbus.TOPIC_AGENT_REQUESTS e o método publicar_solicitacao() dos
# simuladores). Usada por:
#
#   - Interfaces humanas (app, Telegram, assistente de voz):
#     origem='human_text' ou 'human_voice'. Sempre tratada como
#     linguagem natural. Se não houver login/id_agent conhecido,
#     pode vir com nome_informado (o nome que a própria pessoa
#     disse) - o servidor tenta resolver automaticamente contra
#     database/agents.json (ver definitions.resolverAgentePorNome).
#
#   - O próprio servidor, quando quiser registrar uma solicitação
#     gerada por rotina agendada ou por erro de sistema/operação
#     (origem='system_scheduled' ou 'system_error') sem precisar
#     falar Kafka diretamente. Internamente, porém, preferimos
#     chamar eventbus.publish_agent_request() direto (é o que
#     job_solicitacao_agendada() faz abaixo) - esta rota existe para
#     quem só tem acesso REST (ex.: outro serviço, script externo).
#
# Em qualquer caso, o efeito é o mesmo: constrói o envelope padrão
# (request_uid, timestamp, natural_language) e publica em
# eventbus.TOPIC_AGENT_REQUESTS. Não grava nada em task.json - isso é
# responsabilidade de quem CONSOME esse tópico (o gerador de lista de
# tarefas), que decide se e quais tarefas essa solicitação vira.
@app.route('/agentrequests', methods=['POST'])
def add_agent_request():
    data = request.json

    if not data:
        return jsonify({'error': 'No data provided'}), 400

    origem = data.get('origem')
    if origem not in eventbus.ORIGENS_VALIDAS:
        return jsonify({
            'error': (
                f"campo 'origem' obrigatório e deve ser um de "
                f"{eventbus.ORIGENS_VALIDAS}"
            )
        }), 400

    conteudo = data.get('conteudo')
    if not conteudo:
        return jsonify({
            'error': "campo 'conteudo' é obrigatório (o corpo da solicitação)"
        }), 400

    id_agent = data.get('id_agent')
    position = data.get('position')

    # EXTENSÃO - RESOLUÇÃO POR TELEGRAM: identificação mais
    # confiável que por nome, porque vem do próprio Telegram
    # (update.message.from_user.id), não depende da pessoa dizer o
    # nome certo na frase. Tentada ANTES de nome_informado por isso.
    # id_telegram é só um dado de entrada para esta resolução - não
    # é gravado no evento publicado (o evento carrega id_agent, já
    # resolvido).
    id_telegram = data.get('id_telegram')
    if id_agent is None and id_telegram:
        id_agent_resolvido = definitions.resolverAgentePorTelegram(id_telegram)
        if id_agent_resolvido is not None:
            id_agent = id_agent_resolvido
            print(
                f"[SOLICITAÇÃO] id_telegram={id_telegram} resolvido para "
                f"id_agent={id_agent}"
            )
        else:
            print(
                f"[SOLICITAÇÃO] id_telegram={id_telegram} não cadastrado "
                f"em nenhum agente - id_agent continua None"
            )

    # EXTENSÃO - RESOLUÇÃO POR NOME: quando a solicitação chega sem
    # id_agent nem id_telegram (comum em pedidos humanos vindos de
    # um computador ou outro meio sem login), mas com um nome dito
    # pela própria pessoa, tentamos casar esse nome com um agente
    # humano cadastrado. Se o nome for ambíguo ou não bater com
    # ninguém, id_agent continua None - a solicitação segue mesmo
    # assim, só sem essa identificação.
    nome_informado = data.get('nome_informado')
    if id_agent is None and nome_informado:
        id_agent_resolvido = definitions.resolverAgentePorNome(nome_informado)
        if id_agent_resolvido is not None:
            id_agent = id_agent_resolvido
            print(
                f"[SOLICITAÇÃO] nome_informado='{nome_informado}' "
                f"resolvido para id_agent={id_agent}"
            )
        else:
            print(
                f"[SOLICITAÇÃO] nome_informado='{nome_informado}' não "
                f"resolvido (ambíguo ou não encontrado) - id_agent "
                f"continua None"
            )

    data.setdefault('request_uid', str(uuid.uuid4()))
    trace_record('request_received_boundary',request_uid=data['request_uid'])
    payload, sucesso = eventbus.publish_agent_request(
        origem=origem,
        id_agent=id_agent,
        position=position,
        request_uid=data.get('request_uid'),
        conteudo=conteudo,
        nome_informado=nome_informado,
        # Força canal='rest' independente do que o corpo mandar -
        # esta rota É o canal REST; um chamador não pode alegar ter
        # entrado via Kafka através dela.
        canal='rest',
        relayed_by_agent=None,
        # Opcional: permite que um serviço externo (ex.: um bot, um
        # script de monitoramento) se identifique como QUAL
        # COMPONENTE gerou a solicitação, útil sobretudo em
        # system_scheduled/system_error onde id_agent normalmente
        # é None. Ex.: "monitoramento-externo/verificacao-bateria".
        componente_origem=data.get('componente_origem'),
    )

    trace_record('request_published' if sucesso else 'request_publish_failed',request_uid=payload['request_uid'])
    print(
        f"[SOLICITAÇÃO/{'PUBLICADA' if sucesso else 'FALHOU'}] "
        f"origem={origem} | canal=rest | id_agent={id_agent} | "
        f"nome_informado={nome_informado} | position={position} | "
        f"request_uid={payload['request_uid']}"
    )

    if sucesso:
        return jsonify({
            'message': 'Solicitação publicada com sucesso',
            'request_uid': payload['request_uid'],
        }), 200
    else:
        return jsonify({
            'error': 'Falha ao publicar a solicitação no Kafka (broker indisponível?)',
            'request_uid': payload['request_uid'],
        }), 503
###################################################################################################
################################## AÇÕES DE UPLOAD E DOWNLOAD #######################################
UPLOAD_FOLDER = 'contextdatabase/download'
ALLOWED_EXTENSIONS = {'txt', 'pdf', 'png', 'jpg', 'jpeg', 'gif'}

app.config['UPLOAD_FOLDER'] = UPLOAD_FOLDER

# Função para verificar se a extensão do arquivo é permitida
def allowed_file(filename):
    return '.' in filename and \
           filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS

# Rota para fazer download de arquivos
@app.route('/download/<filename>', methods=['GET'])
def download_file(filename):
    return send_file(os.path.join(app.config['UPLOAD_FOLDER'], filename), as_attachment=True)

# Rota para fazer upload de arquivos
@app.route('/upload', methods=['POST'])
def upload_file():
    # Verifica se o arquivo foi enviado na requisição
    if 'file' not in request.files:
        return 'Nenhum arquivo enviado', 400

    file = request.files['file']

    # Verifica se o nome do arquivo é vazio
    if file.filename == '':
        return 'Nome de arquivo vazio', 400

    # Verifica se o arquivo tem uma extensão permitida
    if file and allowed_file(file.filename):
        # Salva o arquivo na pasta de upload
        file.save(os.path.join(app.config['UPLOAD_FOLDER'], file.filename))
        return 'Arquivo enviado com sucesso', 200
    else:
        return 'Extensão de arquivo não permitida', 400
################################### ROTA DE ERRO GERAL ############################################
@app.errorhandler(404)
def not_found(error):
    return json.dumps({'error': 'Endpoint not found'}), 404
####################################### PORTA SERVIDOR ########################################
#DESCOBRIR O IP Local----------------------------------------------------------------------------
def get_local_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # Conecta a um IP externo arbitrário para obter o IP local
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
    except Exception:
        ip = "127.0.0.1"  # Fallback para localhost caso algo dê errado
    finally:
        s.close()
    return ip

# EXTENSÃO - SOBE O KAFKA JÁ NO IP DA REDE ATUAL, AUTOMATICAMENTE
# ------------------------------------------------------------------
# Antes, era preciso rodar um script à parte (subir_kafka.sh /
# subir_kafka.bat) para o Kafka anunciar o IP certo a cada troca de
# rede. Agora o próprio server.py faz isso sozinho ao iniciar: usa o
# MESMO IP que já calcula para se anunciar (get_local_ip()) e chama
# "docker compose up -d" passando esse IP como MAESTRO_HOST - o
# Kafka do docker-compose.yml lê essa variável em
# KAFKA_ADVERTISED_LISTENERS. Ou seja: rodar "python server.py" já
# basta, em qualquer rede.
#
# "docker compose up -d" é seguro de chamar toda vez, mesmo com o
# Kafka já no ar: se o IP não mudou desde a última vez, ele não faz
# nada; se mudou (trocou de rede), ele recria só o container do
# Kafka para aplicar o novo endereço - o histórico no volume
# kafka-data não é afetado.
#
# Nunca impede o servidor de subir: se o Docker não estiver
# instalado, não estiver rodando, ou o docker-compose.yml não for
# encontrado, apenas avisa e segue em frente - útil para quem
# prefere gerenciar o Kafka manualmente ou rodá-lo em outra máquina.
# Para desativar esse comportamento automático, defina a variável de
# ambiente MAESTRO_AUTO_KAFKA=0 antes de rodar o servidor.
def subir_kafka_com_ip_atual(ip):
    if os.environ.get('MAESTRO_AUTO_KAFKA', '1') == '0':
        print("[KAFKA] Subida automática desativada (MAESTRO_AUTO_KAFKA=0).")
        return

    script_dir = os.path.dirname(os.path.abspath(__file__))
    compose_path = os.path.join(script_dir, 'docker-compose.yml')

    if not os.path.isfile(compose_path):
        print(
            "[KAFKA] docker-compose.yml não encontrado ao lado de "
            "server.py - pulando subida automática do Kafka."
        )
        return

    env = os.environ.copy()
    env['MAESTRO_HOST'] = ip

    print(f"[KAFKA] Subindo/atualizando Kafka com MAESTRO_HOST={ip}...")
    try:
        resultado = subprocess.run(
            ['docker', 'compose', 'up', '-d'],
            cwd=script_dir,
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        if resultado.returncode == 0:
            print(f"[KAFKA] OK - anunciado em {ip}:9092.")
        else:
            print(
                "[KAFKA] 'docker compose up -d' retornou erro - o "
                "servidor REST continua subindo normalmente, mas "
                "confira o Docker manualmente:\n"
                f"{resultado.stderr.strip()}"
            )
    except FileNotFoundError:
        print(
            "[KAFKA] Comando 'docker' não encontrado neste PATH - "
            "pulando subida automática (instale o Docker ou suba o "
            "Kafka manualmente com subir_kafka.sh / subir_kafka.bat)."
        )
    except subprocess.TimeoutExpired:
        print(
            "[KAFKA] 'docker compose up -d' demorou demais (>60s) - "
            "pulando, confira o Docker manualmente."
        )
    except Exception as e:
        print(f"[KAFKA] Erro inesperado ao subir o Kafka automaticamente: {e}")

# Rodando o servidor com Waitress---------------------------------------------------------------
if __name__ == "__main__":
    local_ip = get_local_ip()

    # Sobe/realinha o Kafka com o IP desta rede ANTES de iniciar as
    # threads que dependem dele (listener de status, scheduler) e
    # antes do Flask/Waitress começar a aceitar requisições - assim,
    # já na primeira tarefa, o Kafka está anunciando o endereço
    # certo para quem estiver testando em outra máquina.
    subir_kafka_com_ip_atual(local_ip)

    # ------------------------------------------------------------
    # INICIA O LISTENER KAFKA DE STATUS DOS AGENTES (background)
    # ------------------------------------------------------------
    # Thread daemon: encerra sozinha quando o processo principal do
    # servidor termina. Não bloqueia a subida do Flask/Waitress
    # mesmo se o broker Kafka ainda não estiver disponível (o
    # próprio loop do listener espera e reconecta sozinho).
    threading.Thread(
        target=agent_status_kafka_listener,
        name='agent-status-kafka-listener',
        daemon=True,
    ).start()

    # ------------------------------------------------------------
    # INICIA O AGENDADOR DE SOLICITAÇÕES (background)
    # ------------------------------------------------------------
    # Roda job_solicitacao_agendada() no intervalo configurado
    # (padrão: 300s). Thread daemon, mesmo padrão do listener acima.
    threading.Thread(
        target=run_scheduler,
        name='agent-request-scheduler',
        daemon=True,
    ).start()

    print(f"Servidor rodando em http://{local_ip}:8000")  # Exibe o IP detectado
    serve(app, host="0.0.0.0", port=8000, threads=16)
