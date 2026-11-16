import json
import os
import uuid
import csv
import time
from datetime import datetime
#----------------------------------------------------------------------
# IDENTIFICADOR DO EXPERIMENTO (item 9/14 da análise)
#----------------------------------------------------------------------
# Cada linha gravada nos CSVs de performance passa a carregar um
# 'experiment_id', evitando que execuções diferentes fiquem
# misturadas no mesmo arquivo sem como distinguir uma da outra.
#
# Por padrão, gera um id novo a cada vez que o servidor sobe
# (ex.: run_20260820_181500). Para rodadas comparativas
# controladas (ex.: "kafka_5agents_run01"), defina a variável de
# ambiente EXPERIMENT_ID antes de iniciar o servidor:
#
#     export EXPERIMENT_ID=kafka_5agents_run01
#     python server.py
#----------------------------------------------------------------------
EXPERIMENT_ID = os.environ.get(
    "EXPERIMENT_ID",
    f"run_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
)

#----------------------------------------------------------------------
# IMPORT JSON FILE
json_file = "database/agents.json"

#----------------------------------------------------------------------
#READ JSON FILE AND PREPARE IT TO BE USED
def read_json( ):
    with open(json_file, "r") as file:
        data = json.load(file)
        return data
#---------------------------GET----------------------------------------
#----------------------------------------------------------------------
#ALL AGENTS || FUNCTION ALL AGENTS
def getAllAgents():
    agents = read_json()
    return agents
#----------------------------------------------------------------------
#FIND AGENT BY ID || FUNCTION GET AGENT ID
def getAgentID(agent_id):
    data = read_json()
    agents = data.get('agents',[])
    for agent in agents:
        if agent['id'] == agent_id:
            return agent
#----------------------------------------------------------------------
#FIND AGENT BY ID TELEGRAM || FUNCTION GET AGENT TELEGRAM
def getAgentTelegram(id_telegram):
    data = read_json()
    agents = data.get('agents',[])
    for agent in agents:
        if agent['id_telegram'] == id_telegram:
            name = agent.get('name',{})
            return name
#---------------------------------------------------------------------
# EXTENSÃO - SOLICITAÇÕES: RESOLVER AGENTE PELO ID DO TELEGRAM
# ------------------------------------------------------------------
# Identificação mais confiável que resolverAgentePorNome(): o
# id_telegram vem do próprio Telegram (update.message.from_user.id),
# não depende da pessoa dizer o nome certo na frase.
def resolverAgentePorTelegram(id_telegram):
    if not id_telegram:
        return None

    data = read_json()
    for agent in data.get('agents', []):
        if agent.get('id_telegram') == id_telegram:
            return agent.get('id')

    return None
#---------------------------------------------------------------------
#FIND AGENTS WHIT TELEGRAM || FUNCTION GET BUSCAR USUARIOS
def BuscarUsuarios():
    data = read_json()  # Certifique-se de que essa função retorna o JSON corretamente
    usuarios_com_telegram = []

    # Acessando a chave 'agents' corretamente
    for agent in data.get('agents', []):
        if agent.get('id_telegram'):  # Verifica se 'id_telegram' existe
            # Formata corretamente o f-string
            usuario = {
                'id': agent['id'],
                'name': f"{agent['name']['prefix']} {agent['name']['first_name']} {agent['name']['last_name']}",
                'id_telegram': agent['id_telegram']
            }
            usuarios_com_telegram.append(usuario)

    return usuarios_com_telegram
#----------------------------------------------------------------------
#FIND AGENT POSITION THROUGH ID || FUNCTION GET POSE
def getPose(agent_id):
    try:
        # Abrir o arquivo JSON e carregar os dados
        with open('database/agents.json', 'r') as file:
            data = json.load(file)
            
            # Procurar o agente pelo ID e retornar a pose
            for agent in data['agents']:
                if agent.get('id') == agent_id:
                    return agent.get('pose', None)  # Retorna a pose se existir
    except (FileNotFoundError, json.JSONDecodeError):
        return None  # Retorna None se houver problemas ao ler o arquivo

    return None  # Retorna None se o agente não for encontrado  
#----------------------------------------------------------------------
#FIND AGENT CURRTENT ROOM THROUGH ID || FUNCTION GET ROOM
def getRoom(agent_id):
    try:
        # Abrir o arquivo JSON e carregar os dados
        with open('database/agents.json', 'r') as file:
            data = json.load(file)
            
            # Procurar o agente pelo ID e retornar a sala atual
            for agent in data['agents']:
                if agent.get('id') == agent_id:
                    return agent.get('current_room', None)  # Retorna a sala atual se existir
    except (FileNotFoundError, json.JSONDecodeError):
        return None  # Retorna None se houver problemas ao ler o arquivo

    return None  # Retorna None se o agente não for encontrado
#----------------------------------------------------------------------
#FIND AGENT NAME THROUGH ID || FUNCTION GET NAME
def getName(agent_id):
    data = read_json()
    agents = data.get('agents', [])
    for agent in agents:
        if agent.get('id') == agent_id:
            name = agent.get('name',{})
            return name
#----------------------------------------------------------------------
#FIND AGENT TYPE THROUGH ID || FUNCTION GET TIPO
def getTipo(agent_id):
    data = read_json()
    agents = data.get('agents', [])
    for agent in agents:
        if agent.get('id') == agent_id:
            tipo = agent.get('type',{})
            return tipo 
#----------------------------------------------------------------------
#FIND AGENT CAPACITY THROUGH ID || FUNCTION GET CAPACITY
def getCapacity(agent_id):
    data = read_json()
    agents = data.get('agents', [])
    for agent in agents:
        if agent.get('id') == agent_id:
            capacity = agent.get('capacity',{})
            return capacity   
#----------------------------------------------------------------------
#FIND AGENT TARGET LIST THROUGH ID || FUNCTION GET TARGET
def getTarget(agent_id):
    data = read_json()
    agents = data.get('agents', [])
    for agent in agents:
        if agent.get('id') == agent_id:
            target = agent.get('target_list',{})
            return target
#---------------------------------------------------------------------
#FIND AGENT BY NAME || GET AGENT NAME
def getAgentName(agent_name):
    with open('database/agents.json') as file:
        data = json.load(file)
        agents = data.get('agents',[])
        agent_n = []
        for agent in agents:
            if agent.get('name', {}).get('prefix') == agent_name or agent.get('name', {}).get('first_name') == agent_name or agent.get('name', {}).get('last_name') == agent_name:
                agent_n.append(agent)
        return agent_n
#--------------------------------------------------------------------
# EXTENSÃO - SOLICITAÇÕES: RESOLVER AGENTE HUMANO PELO NOME DITO
# ------------------------------------------------------------------
# Usado quando uma solicitação humana chega sem id_agent (ex.: veio
# de um computador ou outro meio sem login/identificação), mas com
# um nome_informado dito pela própria pessoa (\"eu sou o Felipe\").
def resolverAgentePorNome(nome, apenas_humanos=True):
    """
    Tenta casar um nome informado livremente com um agente
    cadastrado em database/agents.json, comparando (sem diferenciar
    maiúsculas/minúsculas) contra first_name, last_name e prefix.

    Só retorna um id quando há EXATAMENTE UM agente compatível - em
    caso de nome ambíguo (mais de um agente bate) ou nenhum
    encontrado, retorna None, para nunca atribuir uma solicitação à
    pessoa errada. apenas_humanos=True (padrão) restringe a busca a
    agentes do tipo 'human', para "Felipe" não casar por engano com
    um robô/IoT que tenha um nome parecido.
    """
    if not nome:
        return None

    nome_normalizado = str(nome).strip().lower()
    if not nome_normalizado:
        return None

    data = read_json()
    agentes = data.get('agents', [])
    candidatos = []

    for agent in agentes:
        if apenas_humanos and agent.get('type') != 'human':
            continue

        nome_info = agent.get('name', {})
        campos = [
            nome_info.get('first_name', ''),
            nome_info.get('last_name', ''),
            nome_info.get('prefix', ''),
        ]
        if any(str(c).strip().lower() == nome_normalizado for c in campos):
            candidatos.append(agent['id'])

    if len(candidatos) == 1:
        return candidatos[0]

    return None
#--------------------------------------------------------------------
# INSERT NEW AGENT || FUNCTION ADD AGENT
agents_file = 'database/agents.json'

def load_agents():
    try:
        with open(agents_file, 'r') as f:
            data = json.load(f)
            if 'agents' in data:
                return data['agents']
            else:
                return []
    except FileNotFoundError:
        return []

def save_agents(agents):
    data = {'agents': agents}
    with open(agents_file, 'w') as f:
        json.dump(data, f, indent=4)

def is_unique_agent_id(agents, agent_id):
    return all(agent.get('id') != agent_id for agent in agents)

def addAgent(agent_data):
    agents = load_agents()

    # Campos obrigatórios mínimos
    required_fields = ['name', 'type']
    for field in required_fields:
        if field not in agent_data:
            return False, {'error': f'Missing required field: {field}'}

    # ID: usa o enviado OU gera automático
    agent_id = agent_data.get('id')

    if agent_id is None:
        # faixa de agentes (seguindo seu padrão 0–999)
        min_id = 0
        max_id = 999
        agent_id = generate_id(min_id, max_id)

        while not is_unique_agent_id(agents, agent_id):
            agent_id = generate_id(min_id, max_id)

    else:
        # valida duplicidade
        if not is_unique_agent_id(agents, agent_id):
            return False, {'error': 'Agent ID already exists'}

    # monta agente final
    new_agent = {'id': agent_id}
    new_agent.update(agent_data)

    # adiciona
    agents.append(new_agent)

    # salva
    save_agents(agents)

    return True, {'message': 'Agent added successfully', 'id': agent_id}
#########################################################################
#TEST AGENT EXISTS
def agentExists(agent_id):
    with open('database/agents.json') as file:
        data = json.load(file)
        agent_list = data.get('agents',[])
        for agent in agent_list:
            if agent.get('id') == agent_id:
                return True
        return False
########################################################################
#TEST ROOM EXISTIS BY NAME
def RoomExists(room_name):
    with open('database/rooms.json') as file:
        data = json.load(file)
        room_list = data.get('rooms',[])
        for room in room_list:
            if room.get('name') == room_name:
                return True
        return False
#----------------------------------------------------------------------
#ALL ROOMS || FUNCTION ALL ROOMS
def getAllRooms():
    with open('database/rooms.json') as file:
        rooms = json.load(file)
    return rooms
#----------------------------------------------------------------------
#FIND ROOM BY NAME || FUNCTION GET ROOM NAME
def getRoomName(room_name):
    with open('database/rooms.json') as file:
        data = json.load(file)
    rooms = data.get('rooms',[])
    for room in rooms:
        if room['name'] == room_name:
            return room
#----------------------------------------------------------------------------
#GET AGENTS IN ROOM || FUNCTION GET AGENTS ROOM
def getAgentsRoom(room_name):
    with open('database/rooms.json') as rooms_file:
        rooms_data = json.load(rooms_file)
    with open('database/agents.json') as agents_file:
        agents_data = json.load(agents_file)

    room_n = None
    for room in rooms_data.get('rooms', []):
        if room.get('name') == room_name:
            room_n = room.get('name')
            break
    if room_n:
        agents_in_room = []
        for agent in agents_data.get('agents', []):
            if agent.get('current_room') == room_n:
                agents_in_room.append(agent.get('name'))

        return agents_in_room
    return None
#----------------------------------------------------------------------------
#GET OBJECTS IN ROOM || FUNCTION GET OBJECTS ROOM
def getObjectsRoom(room_name):
    with open('database/rooms.json') as rooms_file:
        rooms_data = json.load(rooms_file)
    with open('database/objects.json') as objects_file:
        objects_data = json.load(objects_file)

    room_n = None
    for room in rooms_data.get('rooms', []):
        if room.get('name') == room_name:
            room_n = room.get('name')
            break
    if room_n:
        objects_in_room = []
        for object in objects_data.get('objects', []):
            if object.get('localization') == room_n:
                objects_in_room.append( object.get('name'))

        return objects_in_room
    return None
#----------------------------------------------------------------------
#CONNECTIONS OF THE ROOMS || FUNCTION GET CONNECTIONS
def getConnections(room_name):
    with open('database/rooms.json') as file:
        data = json.load(file)
    rooms = data.get('rooms',[])
    for room in rooms:
        if room.get('name') == room_name:
            connections = room.get('connections',{})
            return connections
#----------------------------------------------------------------------
#LOCAL FRAME OF THE ROOMS || FUNCTION GET FRAME
def getFrame(room_name):
    with open('database/rooms.json') as file:
        data = json.load(file)
    rooms = data.get('rooms',[])
    for room in rooms:
        if room.get('name') == room_name:
            frame = room.get('local_frame',{})
            return frame  
#-----------------------------------------------------------------------
#LOCAL AREA OF THE ROOMS || FUNCTION GET AREA
def getArea(room_name):
    with open('database/rooms.json') as file:
        data = json.load(file)
    rooms = data.get('rooms',[])
    for room in rooms:
        if room.get('name') == room_name:
            area = room.get('area',{})
            return area  
#-----------------------------------------------------------------------
#CENTROIDE OF THE ROOMS || FUNCTION GET CENTROIDE
def getCentroide(room_name):
    with open('database/rooms.json') as file:
        data = json.load(file)
    rooms = data.get('rooms',[])
    for room in rooms:
        if room.get('name') == room_name:
            centro = room.get('room_center',{})
            return centro  
#-----------------------------------------------------------------------
#DOORS OF THE ROOMS || FUNCTION GET DOORSROOM
def getDoorsRoom(room_name):
    with open('database/rooms.json') as file:
        data = json.load(file)
    rooms = data.get('rooms',[])
    for room in rooms:
        if room.get('name') == room_name:
            doors = room.get('doors',{})
            return doors  
#######################################################################
#----------------------------------------------------------------------
#ALL OBJECTS || FUNCTION ALL OBJECTS
def getAllObjects():
    with open('database/objects.json') as file:
        objects = json.load(file)
    return objects
#----------------------------------------------------------------------
#FIND OBJECT BY ID || FUNCTION GET OBJECT
def getObject(object_id):
    with open('database/objects.json') as file:
        data = json.load(file)
    objects = data.get('objects',[])
    for object in objects:
        if object['id'] == object_id:
            return object
#FIND OBJECT RESOURCES || FUNCTION GET RESOURCES
def getResources(object_id):
    with open('database/objects.json') as file:
        data = json.load(file)
    objects = data.get('objects', [])
    for object in objects:
        if object.get('id') == object_id:
            resources = object.get('resources',{})
            return resources
#FIND OBJECT INTERACTIONS || FUNCTION GET INTERACTIONS
def getInteractions(object_id):
    with open('database/objects.json') as file:
        data = json.load(file)
    objects = data.get('objects', [])
    for object in objects:
        if object.get('id') == object_id:
            resources = object.get('resources',{})
            interactions = resources.get('interactions',{})
            return interactions
#FIND OBJECT POSITION THROUGH ID || FUNCTION GET POSE OBJECT
def getPoseObject(object_id):
    # Abrir o arquivo JSON e carregar os dados
    try:
        with open('database/objects.json', 'r') as file:
            data = json.load(file)

            # Procurar o objeto pelo ID e retornar a 'pose' se encontrado
            for obj in data['objects']:
                if obj.get('id') == object_id:
                    return obj.get('pose', None)  # Retorna 'pose' ou None se não existir

    except (FileNotFoundError, json.JSONDecodeError):
        return None  # Retorna None se houver um problema ao ler o arquivo

    return None  # Retorna None se o objeto não for encontrado 
#FIND  FRONT OBJECT POSITION THROUGH ID || FUNCTION GET FRONT POSE OBJECT
def getFrontPoseObject(object_id):
    # Abrir o arquivo JSON e carregar os dados
    try:
        with open('database/objects.json', 'r') as file:
            data = json.load(file)

            # Procurar o objeto pelo ID e retornar a 'in_front_pose' se encontrado
            for obj in data['objects']:
                if obj.get('id') == object_id:
                    return obj.get('in_front_pose', None)  # Retorna 'in_front_pose' ou None se não existir

    except (FileNotFoundError, json.JSONDecodeError):
        return None  # Retorna None se houver um problema ao ler o arquivo

    return None  # Retorna None se o objeto não for encontrado
#FIND  FRONT OBJECT POSITION THROUGH NAME || FUNCTION GET FRONT POSE OBJECT NAME
def getFrontPoseObjectName(object_name):
    # Abrir o arquivo JSON e carregar os dados
    try:
        with open('database/objects.json', 'r') as file:
            data = json.load(file)

            # Procurar o objeto pelo nome e retornar a 'in_front_pose' se encontrado
            for obj in data['objects']:
                if obj.get('name') == object_name:
                    return obj.get('in_front_pose', None)  # Retorna 'in_front_pose' ou None se não existir

    except (FileNotFoundError, json.JSONDecodeError):
        return None  # Retorna None se houver um problema ao ler o arquivo

    return None  # Retorna None se o objeto não for encontrado
#FIND  ON TOP OBJECT POSITION THROUGH ID || FUNCTION GET ON TOP OBJECT
def getOntopObject(object_id):
    # Abrir o arquivo JSON e carregar os dados
    try:
        with open('database/objects.json', 'r') as file:
            data = json.load(file)

            # Procurar o objeto pelo ID e retornar o valor de 'on_top' se encontrado
            for obj in data['objects']:
                if obj.get('id') == object_id:
                    return obj.get('on_top', None)  # Retorna 'on_top' ou None se não existir

    except (FileNotFoundError, json.JSONDecodeError):
        return None  # Retorna None se houver um problema ao ler o arquivo

    return None  # Retorna None se o objeto não for encontrado  
#FIND OBJECT BY NAME || GET OBJECT NAME
def getObjectName(object_name):
    with open('database/objects.json') as file:
        data = json.load(file)
        objects = data.get('objects',[])
        object_n = []
        for object in objects:
            if object.get('name') == object_name:
                object_n.append(object)
        return object_n
#FIND OBJECT LOCAL PLACE THROUGH ID || FUNCTION GET PLACE OBJECT
def getPlaceObject(object_id):
    with open('database/objects.json') as file:
        data = json.load(file)
        objects = data.get('objects', [])
        for object in objects:
            if object.get('id') == object_id:
                place = object.get('local_places',{})
        return place
    return None 
#-----------------------------------------------------------------------
#CONFIRM TYPE ELEMENT || FUNCTION GET CONFIRM
def getConfirm(confirm_id):
    with open('database/rooms.json') as rooms_file:
        rooms_data = json.load(rooms_file)
    with open('database/objects.json') as objects_file:
        objects_data = json.load(objects_file)
    with open('database/agents.json') as agents_file:
        agents_data = json.load(agents_file)
    rooms = rooms_data.get('rooms',[])
    objects = objects_data.get('objects',[])
    agents = agents_data.get('agents',[])
    for object in objects:
        if object['id'] == confirm_id:
            return 'Object', object['name']
    for room in rooms:
        if room['id'] == confirm_id:
            return 'Room', room['name']
    #No caso dos agentes, só serão retornados os campos que não forem nulos
    for agent in agents:
        if agent['id'] == confirm_id:
            result = ('Agent',)
            prefix = agent.get('name',{}).get('prefix')
            first = agent.get('name',{}).get('first_name')
            last = agent.get('name',{}).get('last_name')
            if prefix is not None:
                result += (prefix,)
            if first is not None:
                result += (first,)
            if last is not None:
                result += (last,)
            return result
    return None
#-----------------------------------------------------------------------
#ID TYPE (AGENT OR ROOM OR OBJECT) || FUNCTION GET TYPE
def getType(search_id):
    agents = (0,999)
    rooms = (1000,1999)
    objects = (2000,99999)
    if agents[0] <= search_id <= agents[1]:
        return "ID Agent"
    elif rooms[0] <= search_id <= rooms[1]:
        return "ID Room"
    elif objects[0] <= search_id <= objects[1]:
        return "ID Object"
    else:
        return "Type Not Found"
#-----------------------------------------------------------------------------------------
#TYPE (AGENT OR ROOM OR OBJECT) BY NAME || FUNCTION GET TYPE BY NAME
def getTypeByName(search_name):
    # Carregar dados dos arquivos
    with open('database/agents.json', 'r') as file:
        agents = json.load(file)

    with open('database/rooms.json', 'r') as file:
        rooms = json.load(file)

    with open('database/objects.json', 'r') as file:
        objects = json.load(file)

    # Verificar se o nome está na lista de agentes
    for agent in agents['agents']:
        # Verifica se o prefixo, primeiro nome ou sobrenome contém o search_name
        if (search_name.lower() in agent['name']['prefix'].lower() or
                search_name.lower() in agent['name']['first_name'].lower() or
                search_name.lower() in agent['name']['last_name'].lower()):
            return "Agent"

    # Verificar se o nome está na lista de salas
    for room in rooms['rooms']:
        if search_name.lower() in room['name'].lower():
            return "Room"

    # Verificar se o nome está na lista de objetos
    for obj in objects['objects']:
        if search_name.lower() in obj['name'].lower():
            return "Object"

    return None
#----------------------------------------------------------------------
#GET MAPS || FUNCTION GET MAPS
def getMaps():
    with open('database/maps.json') as file:
        maps = json.load(file)
    return maps
#######################################################################      
#------------------------------PUT------------------------------------
#---------------------------------------------------------------------
#ACTIONS PUT WITH ATRIBUTTES OF AGENTS
def updateAgent(agent_id, new_data):
    field_pattern = {'name', 'type', 'capacity', 'pose', 'current_room', 'target_list'}  # Padrão de campos permitidos
    
    with open("database/agents.json", "r+") as file:
        data = json.load(file)
        agents = data.get('agents', [])
        
        for agent in agents:
            if agent.get('id') == agent_id:
                updated = False  # Flag para verificar se houve alteração
                for key, value in new_data.items():
                    if key in field_pattern:
                        agent[key] = value
                        updated = True
                    else:
                        return False, "Field not allowed: {}".format(key)
                if updated:
                    file.seek(0)
                    file.truncate()
                    json.dump(data, file)
                    return True, "Agent update"
                else:
                    return False, "Agent not update"
        
        return False, "Not Agent"
#---------------------------------------------------------------------
#UPDATE POSE AGENTE 
def updateAgentPose(agent_id, new_data):
    new_pose = new_data.get('pose')

    # Verifica se a nova pose é válida
    if not isinstance(new_pose, list) or len(new_pose) != 3:
        return False  # Retorna falso se a nova pose não for uma lista de 3 elementos

    try:
        # Carregar os dados do arquivo agents.json
        with open('database/agents.json', 'r+') as file:
            data = json.load(file)
            
            # Encontrar o agente pelo ID e atualizar sua pose
            for agent in data['agents']:
                if agent['id'] == agent_id:
                    agent['pose'] = new_pose  # Atualiza a pose
                    break
            else:
                return False  # Retorna falso se o agente não for encontrado
            
            # Retorna ao início do arquivo para reescrever o JSON atualizado
            file.seek(0)
            json.dump(data, file, indent=4)
            file.truncate()  # Remove dados antigos não sobrescritos

    except (FileNotFoundError, json.JSONDecodeError):
        return False  # Retorna falso se houver problemas ao ler o arquivo

    return True  # Retorna verdadeiro se a atualização for bem-sucedida
#---------------------------------------------------------------------
#UPDATE CURRENT ROOM AGENTE 
def updateAgentRoom(agent_id, new_data):
    new_room = new_data.get('current_room')

    # Verifica se a nova sala é uma string
    if not isinstance(new_room, str):
        return False  # Retorna falso se a nova sala não for uma string

    try:
        # Carregar os dados do arquivo agents.json
        with open('database/agents.json', 'r+') as file:
            data = json.load(file)
            
            # Encontrar o agente pelo ID e atualizar sua sala
            for agent in data['agents']:
                if agent['id'] == agent_id:
                    agent['current_room'] = new_room  # Atualiza a sala
                    break
            else:
                return False  # Retorna falso se o agente não for encontrado
            
            # Retorna ao início do arquivo para reescrever o JSON atualizado
            file.seek(0)
            json.dump(data, file, indent=4)
            file.truncate()  # Remove dados antigos não sobrescritos

    except (FileNotFoundError, json.JSONDecodeError):
        return False  # Retorna falso se houver problemas ao ler o arquivo

    return True  # Retorna verdadeiro se a atualização for bem-sucedida
#---------------------------------------------------------------------
#UPADATE REMOVE MAPS
def updateMapsRemove(new_data):
    with open("database/maps.json", "r+") as file:
        data = json.load(file)
        maps = data.get('maps', [])
                # Verificar se a chave 'remove' está presente no novo dado e se é uma lista
        if 'remove' in new_data and isinstance(new_data['remove'], list):
                    # Armazenar a lista após os dois pontos no novo remove
            maps['remove'] = new_data['remove']
            file.seek(0)
            json.dump(data, file)
            file.truncate()
            return True
        else:
            return False  # Retorna falso se 'pose' não estiver presente ou não for uma lista no novo dado
#---------------------------------------------------------------------
#UPADATE ADD MAPS
def updateMapsAdd(new_data):
    with open("database/maps.json", "r+") as file:
        data = json.load(file)
        maps = data.get('maps', [])
                # Verificar se a chave 'add' está presente no novo dado e se é uma lista
        if 'add' in new_data and isinstance(new_data['add'], list):
                    # Armazenar a lista após os dois pontos no novo add
            maps['add'] = new_data['add']
            file.seek(0)
            json.dump(data, file)
            file.truncate()
            return True
        else:
            return False  # Retorna falso se 'pose' não estiver presente ou não for uma lista no novo dado
#---------------------------------------------------------------------
#ACTIONS PUT WITH ATRIBUTTES OF OBJECTS
def updateObject(object_id, new_data):
    field_pattern = {'name', 'localization', 'pose', 'description', 'category', 'movement_history', 'status', 'on_top','resources'}  # Padrão de campos permitidos
    
    with open("database/objects.json", "r+") as file:
        data = json.load(file)
        objects = data.get('objects', [])
        
        for obj in objects:
            if obj.get('id') == object_id:
                updated = False  # Flag para verificar se houve alteração
                for key, value in new_data.items():
                    if key in field_pattern:
                        obj[key] = value
                        updated = True
                    else:
                        return False, "Field not allowed: {}".format(key)
                if updated:
                    file.seek(0)
                    file.truncate()
                    json.dump(data, file)
                    return True, "Object update"
                else:
                    return False, "Object not update"
        
        return False, "Not Object"
#-----------------------------------------------------------------------------------------------------------------------
#UPDATE POSE OBJETO
def updateObjectPose(object_id, new_data):
    # Extrair a nova pose do JSON
    new_pose = new_data.get('pose')

    # Verifica se a nova pose é válida (uma lista de 3 elementos)
    if not isinstance(new_pose, list) or len(new_pose) != 3:
        return False

    # Abrir o arquivo JSON e carregar os dados
    try:
        with open('database/objects.json', 'r+') as file:
            data = json.load(file)

            # Localizar e atualizar a pose do objeto com o ID correspondente
            for obj in data['objects']:
                if obj['id'] == object_id:
                    obj['pose'] = new_pose
                    break
            else:
                return False  # Retorna falso se o objeto não for encontrado

            # Reescrever o JSON atualizado no arquivo
            file.seek(0)
            json.dump(data, file, indent=4)
            file.truncate()  # Remove qualquer dado restante não sobrescrito

    except (FileNotFoundError, json.JSONDecodeError):
        return False  # Retorna falso se o arquivo não for encontrado ou o JSON for inválido

    return True
#-----------------------------------------------------------------------------------------------------------------------
#UPDATE FRONT POSE OBJETO
def updateObjectFrontPose(object_id, new_data):
    # Extrair o novo valor para o campo 'in_front_pose' do JSON
    new_front_pose = new_data.get('in_front_pose')

    # Verifica se a nova pose é válida (deve ser uma lista de 3 elementos)
    if not isinstance(new_front_pose, list) or len(new_front_pose) != 3:
        return False

    # Abrir o arquivo JSON e carregar os dados
    try:
        with open('database/objects.json', 'r+') as file:
            data = json.load(file)

            # Localizar e atualizar o campo 'in_front_pose' do objeto com o ID correspondente
            for obj in data['objects']:
                if obj['id'] == object_id:
                    obj['in_front_pose'] = new_front_pose
                    break
            else:
                return False  # Retorna falso se o objeto não for encontrado

            # Reescrever o JSON atualizado no arquivo
            file.seek(0)
            json.dump(data, file, indent=4)
            file.truncate()  # Remove qualquer dado restante não sobrescrito

    except (FileNotFoundError, json.JSONDecodeError):
        return False  # Retorna falso se o arquivo não for encontrado ou o JSON for inválido

    return True
#-----------------------------------------------------------------------------------------------------------------------
#UPDATE ON TOP OBJETO 
def updateObjectOntop(object_id, new_data):
    # Extrair o novo valor para o campo 'on_top' do JSON
    new_on_top = new_data.get('on_top')

    # Verifica se o valor é válido (não nulo e uma string)
    if not isinstance(new_on_top, str) or not new_on_top:
        return False

    # Abrir o arquivo JSON e carregar os dados
    try:
        with open('database/objects.json', 'r+') as file:
            data = json.load(file)

            # Localizar e atualizar o campo 'on_top' do objeto com o ID correspondente
            for obj in data['objects']:
                if obj['id'] == object_id:
                    obj['on_top'] = new_on_top
                    break
            else:
                return False  # Retorna falso se o objeto não for encontrado

            # Reescrever o JSON atualizado no arquivo
            file.seek(0)
            json.dump(data, file, indent=4)
            file.truncate()  # Remove qualquer dado restante não sobrescrito

    except (FileNotFoundError, json.JSONDecodeError):
        return False  # Retorna falso se o arquivo não for encontrado ou o JSON for inválido

    return True
#-----------------------------------------------------------------------------------------------------------------------
#UPDATE PLACE OF LOCAL PLACES
def updateLocalPlace(object_id, new_place):
    # Carrega os dados do arquivo JSON
    with open('database/objects.json', 'r+') as file:
        data = json.load(file)
        
        # Localiza o objeto pelo ID
        for obj in data['objects']:
            if obj['id'] == object_id:
                # Atualiza o campo 'place' no 'local_places'
                for local_place in obj.get('local_places', []):
                    local_place['place'] = new_place
                break
        else:
            return False  # Retorna falso se o objeto não for encontrado
        
        # Retorna ao início do arquivo para reescrever o JSON atualizado
        file.seek(0)
        json.dump(data, file, indent=4)
        file.truncate()  # Remove possíveis dados antigos não sobrescritos

    return True
#-----------------------------------------------------------------------------------------------------------------------
#UPADATE OCUPAÇÃO OF LOCAL PLACES
def updateOccupiedBy(object_id, new_occupied_by_id):
    # Carrega os dados do arquivo JSON
    with open('database/objects.json', 'r+') as file:
        data = json.load(file)
        
        # Localiza o objeto pelo ID
        for obj in data['objects']:
            if obj['id'] == object_id:
                # Atualiza o campo 'occupied_by_id' no 'local_places'
                for local_place in obj.get('local_places', []):
                    local_place['occupied_by_id'] = new_occupied_by_id
                break
        else:
            return False  # Retorna falso se o objeto não for encontrado
        
        # Retorna ao início do arquivo para reescrever o JSON atualizado
        file.seek(0)
        json.dump(data, file, indent=4)
        file.truncate()  # Remove possíveis dados antigos não sobrescritos

    return True
#-----------------------------------------------------------------------------------------------------------------------
#UPDATE LOCAL PLACES
def updateObjectLocalPlaces(object_id, new_local_places):
    # Carrega os dados do arquivo JSON
    with open('database/objects.json', 'r+') as file:
        data = json.load(file)
        
        # Localiza o objeto pelo ID
        for obj in data['objects']:
            if obj['id'] == object_id:
                # Substitui a lista completa de 'local_places'
                obj['local_places'] = new_local_places
                break
        else:
            return False  # Retorna falso se o objeto não for encontrado
        
        # Retorna ao início do arquivo para reescrever o JSON atualizado
        file.seek(0)
        json.dump(data, file, indent=4)
        file.truncate()  # Remove possíveis dados antigos não sobrescritos

    return True
#---------------------------------------------------------------------
#ACTIONS PUT WITH ATRIBUTTES OF ROOMS
def updateRoom(room_name, new_data):
    field_pattern = {'name', 'local_frame', 'connections'}  # Padrão de campos permitidos
    
    with open("database/rooms.json", "r+") as file:
        data = json.load(file)
        rooms = data.get('rooms', [])
        
        for room in rooms:
            if room.get('name') == room_name:
                updated = False  # Flag para verificar se houve alteração
                for key, value in new_data.items():
                    if key in field_pattern:
                        room[key] = value
                        updated = True
                    else:
                        return False, "Field not allowed: {}".format(key)
                if updated:
                    file.seek(0)
                    file.truncate()
                    json.dump(data, file)
                    return True, "Room update"
                else:
                    return False, "Room not update"
        
        return False, "Room Object"
#######################################################################      
#------------------------------POST------------------------------------
#INSERT NEW OBJECT || FUNCTION ADD OBJECT
objects_file = 'database/objects.json'

def load_objects():
    try:
        with open(objects_file, 'r') as f:
            data = json.load(f)
            if 'objects' in data:
                return data['objects']
            else:
                return []
    except FileNotFoundError:
        return []

def save_objects(objects):
    data = {'objects': objects}
    with open(objects_file, 'w') as f:
        json.dump(data, f, indent=4)

def generate_id(min_id, max_id):
    generated_id = uuid.uuid4().int % (max_id - min_id + 1) + min_id
    return generated_id

def is_unique_id(objects, object_id):
    return all(obj.get('id') != object_id for obj in objects)

def addObject(object_data):
    objects = load_objects()

    # Define the desired ID range
    min_id = 2000  # Minimum ID value
    max_id = 99999  # Maximum ID value

    # Check if the required fields are present in the object data
    required_fields = ['name', 'localization', 'pose']
    for field in required_fields:
        if field not in object_data:
            return False, {'error': f'Missing required field: {field}'}

    # Generate a unique ID within the specified range for the object
    object_id = generate_id(min_id, max_id)

    # Check if the generated ID is already used by another object
    while not is_unique_id(objects, object_id):
        object_id = generate_id(min_id, max_id)

    # Create a new object with the ID as the first field
    new_object = {'id': object_id}
    new_object.update(object_data)

    # Add the new object to the list
    objects.append(new_object)

    # Save the updated objects list to the file
    save_objects(objects)

    return True, "success: Object added successfully"
#######################################################################      
#----------------------------DELETE------------------------------------
#DELETE OBJECT || FUNCTION DELETE OBJECT
def deleteObject(object_id):
    with open("database/objects.json", "r+") as file:
        data = json.load(file)
        objects = data.get('objects', [])
        
        for i, obj in enumerate(objects):
            if obj.get('id') == object_id:
                del objects[i]
                file.seek(0)
                file.truncate()
                json.dump(data, file)
                return True
        
        return False
#----------------------------------------------------------------------
#DELETE AGENT || FUNCTION DELETE AGENT
def deleteAgent(agent_id):
    with open("database/agents.json", "r+") as file:
        data = json.load(file)
        agents = data.get('agents', [])
        
        for i, obj in enumerate(agents):
            if obj.get('id') == agent_id:
                del agents[i]
                file.seek(0)
                file.truncate()
                json.dump(data, file)
                return True
        
        return False
#######################################################################      
#------------------------------PATCH------------------------------------
#UPDATE MANY ELEMENTS || FUNCTION UPDATE RESOURCES
def updateResources(updates):
    field_pattern = {'pose'}  # Padrão de campos permitidos
    with open("database/objects.json", "r+") as objects_file:
        with open("database/agents.json", "r+") as agents_file:
            objects_data = json.load(objects_file)
            agents_data = json.load(agents_file)

            for update in updates:
                element_id = update.get('id')  # Obtém o ID da atualização

                if element_id is None:
                    return False, "ID não fornecido em uma das atualizações."

                # Procura o elemento no dicionário de objetos com base no ID
                for obj in objects_data.get('objects', []):
                    if obj.get('id') == element_id:
                        updated = False  # Flag para verificar se houve alteração
                        for key, value in update.items():
                            if key == 'id':
                                continue
                            if key in field_pattern:
                                obj[key] = value
                                updated = True
                            else:
                                return False, f"Campo não permitido: {key}"
                        if updated:
                            objects_file.seek(0)
                            objects_file.truncate()
                            json.dump(objects_data, objects_file)

                # Se não encontrado no dicionário de objetos, procura no dicionário de agentes com base no ID
                for agent in agents_data.get('agents', []):
                    if agent.get('id') == element_id:
                        updated = False  # Flag para verificar se houve alteração
                        for key, value in update.items():
                            if key == 'id':
                                continue
                            if key in field_pattern:
                                agent[key] = value
                                updated = True
                            else:
                                return False, f"Campo não permitido: {key}"
                        if updated:
                            agents_file.seek(0)
                            agents_file.truncate()
                            json.dump(agents_data, agents_file)

    return True, "Recursos atualizados com sucesso"
#########################################################################################
#------------------------------- AÇÕES COM ATIVIDADES ----------------------------------- 
def get_absolute_path(relative_path):
    script_dir = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(script_dir, relative_path)

# GET CÓDIGO TAREFA ------------------------------------------------------------------------
def getIdTask():
    file_path = get_absolute_path('contextdatabase/actionmanager/task.json')
    with open(file_path) as file:
        data = json.load(file)
        actions = data.get('taskactions', [])
        for action in actions:
            if 'id_task' in action:
                return action['id_task']
    return None

# GET AGENTE TAREFA -----------------------------------------------------------------------
def getTaskAgent():
    file_path = get_absolute_path('contextdatabase/actionmanager/task.json')
    with open(file_path) as file:
        data = json.load(file)
        agents = data.get('taskactions', [])
        # Verificando se 'agents' é uma lista de dicionários
        for agent in agents:
            if 'id_agent' in agent:
                return agent['id_agent']
    return None

# GET AÇÃO TAREFA -----------------------------------------------------------------------
def getTaskAction():
    file_path = get_absolute_path('contextdatabase/actionmanager/task.json')
    with open(file_path) as file:
        data = json.load(file)
        actions = data.get('taskactions', [])
        for action in actions:
            if 'action' in action:
                return action['action']
    return None

# GET STATUS TAREFA -----------------------------------------------------------------------
def getTaskStatus():
    file_path = get_absolute_path('contextdatabase/actionmanager/task.json')
    with open(file_path) as file:
        data = json.load(file)
        statuss = data.get('taskactions', [])
        for status in statuss:
            if 'status' in status:
                return status['status']
    return None

# GET INFORMAÇÕES GERAIS TAREFA ------------------------------------------------------------
def getTask():
    file_path = get_absolute_path('contextdatabase/actionmanager/task.json')
    with open(file_path) as file:
        task = json.load(file)
    return task

# GET LISTA DE AÇÕES ----------------------------------------------------------------------
def getActions():
    file_path = get_absolute_path('contextdatabase/actionmanager/actions.json')
    with open(file_path) as file:
        actions = json.load(file)
    return actions

# GET RESULTADO DAS AÇÕES -------------------------------------------------------------------
def getDoneActions():
    file_path = get_absolute_path('contextdatabase/actionmanager/done.txt')
    with open(file_path, 'r') as file:
        doneactions = file.read()
    return doneactions

# GET RACIOCÍNIO DE AÇÕES ----------------------------------------------------------------------
def getReasoning():
    file_path = get_absolute_path('contextdatabase/actionmanager/reasoning.json')
    with open(file_path) as file:
        reasoning = json.load(file)
    return reasoning
#PUT AGENTE DA TAREFA ATUAL----------------------------------------------------------------
# Atualiza o agente da tarefa --------------------------------------------------------------
def updateAgentTask(data):
    file_path = get_absolute_path("contextdatabase/actionmanager/task.json")
    
    # Carrega os dados da tarefa
    with open(file_path, "r") as file:
        task_data = json.load(file)

    # Atualiza o agente se 'id_agent' estiver presente nos dados
    agent_id = data.get('id_agent')
    if agent_id is not None:
        for action in task_data.get('taskactions',[]):
            action['id_agent'] = agent_id

    # Salva os dados da tarefa de volta no arquivo JSON
    try:
        with open(file_path, "w") as file:
            json.dump(task_data, file)
        return True
    except Exception as e:
        print(f"Erro ao salvar os dados da tarefa: {e}")
        return False

# Atualiza o status da tarefa --------------------------------------------------------------
def updateStatusTask(data):
    """
    Atualiza o status da tarefa ATUAL em task.json - mas SOMENTE
    se a tarefa referenciada em `data` (task_uid + id_agent, com
    id_task como reforço) corresponder exatamente à tarefa
    armazenada no servidor.

    Correção da análise (itens 2, 3, 7): antes, qualquer PUT
    /taskactions/status era aplicado a TODAS as entradas de
    taskactions, sem checar se o evento realmente pertencia à
    tarefa esperada. Um 'success' atrasado (de uma tarefa
    antiga) podia então ser interpretado como conclusão da
    tarefa atual errada. Agora a atualização só é aceita quando
    task_uid, id_agent e (se informado) id_task batem com o que
    está gravado no servidor - o servidor é sempre a fonte da
    verdade sobre "qual é a tarefa esperada agora".

    Retorna (bool, str): (sucesso, motivo). Quando sucesso é
    False, o motivo explica POR QUE o update foi rejeitado
    (útil para os logs de correlação do item 8 da análise).
    """
    file_path = get_absolute_path("contextdatabase/actionmanager/task.json")
    if not os.path.exists(file_path):
        return False, "task.json não existe"

    try:
        with open(file_path, "r") as file:
            task_data = json.load(file)
    except (OSError, json.JSONDecodeError):
        return False, "task.json inválido/corrompido"

    new_status = data.get('status')
    expected_task_uid = data.get('task_uid')
    expected_id_agent = data.get('id_agent')
    expected_id_task = data.get('id_task')

    current_time = time.time()
    updated = False
    motivo = "Nenhuma tarefa correspondente encontrada em task.json"

    if new_status is None:
        return False, "Campo 'status' ausente"

    for action in task_data.get('taskactions', []):

        # ------------------------------------------------
        # CORRELAÇÃO EXPLÍCITA (itens 2 e 3 da análise)
        # ------------------------------------------------
        # 'finished' é um sinal de encerramento de LISTA (não de
        # uma tarefa específica) emitido internamente pelo próprio
        # actionmanager.py ao fim do processamento - por isso não
        # exige task_uid/id_agent. Todos os demais status
        # ('busy', 'success', 'error', 'interruption', 'timeout')
        # exigem correlação exata com a tarefa armazenada.
        if new_status != 'finished':
            if expected_task_uid is not None and action.get('task_uid') != expected_task_uid:
                motivo = (
                    f"task_uid não corresponde (esperado={expected_task_uid}, "
                    f"atual={action.get('task_uid')})"
                )
                continue

            if expected_id_agent is not None and action.get('id_agent') != expected_id_agent:
                motivo = (
                    f"id_agent não corresponde (recebido={expected_id_agent}, "
                    f"tarefa pertence a={action.get('id_agent')})"
                )
                continue

            if expected_id_task is not None and action.get('id_task') != expected_id_task:
                motivo = (
                    f"id_task não corresponde (recebido={expected_id_task}, "
                    f"atual={action.get('id_task')})"
                )
                continue

        previous_status = action.get('status')

        if new_status == 'finished':
            action['status'] = 'finished'
            updated = True
            motivo = "OK"
            continue

        # Marca o instante real em que a tarefa entra em execução.
        if new_status == 'busy' and previous_status != 'busy':
            action['start_time_internal'] = current_time
            updated = True

        # Só contabiliza conclusão quando a transição observada é busy -> success.
        elif new_status == 'success' and previous_status == 'busy':
            start_t = action.get('start_time_internal', current_time)
            log_performance_latency(action, start_t, current_time)
            log_system_throughput(task_success=True)
            updated = True

        # Contabiliza erro/interrupção/timeout apenas na primeira entrada nesse estado.
        elif new_status in ('error', 'interruption', 'timeout') and previous_status not in (
            'error', 'interruption', 'success', 'finished', 'timeout'
        ):
            log_system_throughput(task_success=False)
            updated = True

        if previous_status != new_status:
            action['status'] = new_status
            updated = True

        if updated:
            motivo = "OK"

    if updated:
        try:
            with open(file_path, "w") as file:
                json.dump(task_data, file, indent=4)
            return True, motivo
        except OSError as e:
            return False, f"Falha ao gravar task.json: {e}"

    return False, motivo
#########################################################################################
#--------------------------------- AÇÕES COM BUFFER -------------------------------------- 
def get_absolute_path_mess(relative_path):
    script_dir = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(script_dir, relative_path)
#GET MESSAGE------------------------------------------------------------------------------
def getMessage():
    file_path = get_absolute_path_mess('contextdatabase/buffer/message.txt')
    with open(file_path, 'r') as file:
        messagebuffer = file.read()
    return messagebuffer
#GET SPEAK
def getSpeak():
    file_path = get_absolute_path_mess('contextdatabase/buffer/speak.json')
    with open(file_path) as file:
        speak = json.load(file)
    return speak
#GET VISION
def getVision():
    file_path = get_absolute_path_mess('contextdatabase/buffer/vision.json')
    with open(file_path) as file:
        vision = json.load(file)
    return vision
#GET ARUCO
def getAruco():
    file_path = get_absolute_path_mess('contextdatabase/buffer/aruco.json')
    with open(file_path) as file:
        aruco = json.load(file)
    return aruco
#GET TELEGRAM
def getTelegram():
    file_path = get_absolute_path_mess('contextdatabase/buffer/telegram.json')
    with open(file_path) as file:
        telegram = json.load(file)
    return telegram
#TRABALHA COM A LATÊNCIA DE TAREFAS, AUXILIAR AO UPDATE DOS STATUS | PEFORMANCE
def log_performance_latency(action_data, start_t, end_t):
    """
    Grava as latências da tarefa sem fabricar timestamps.

    Se created_at_server estiver ausente, latency_dispatch fica vazio. Assim,
    uma falha de instrumentação não é convertida artificialmente em 0.1 s.
    """
    script_dir = os.path.dirname(os.path.abspath(__file__))
    perf_dir = os.path.join(script_dir, 'performance')
    os.makedirs(perf_dir, exist_ok=True)
    perf_path = os.path.join(perf_dir, 'task_latency_log.csv')

    created_t = action_data.get('created_at_server')

    try:
        file_exists = os.path.isfile(perf_path) and os.path.getsize(perf_path) > 0
        with open(perf_path, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)

            if not file_exists:
                writer.writerow([
                    'experiment_id', 'timestamp', 'task_uid', 'id_task',
                    'id_agent', 'action',
                    'created_unix', 'start_unix', 'end_unix',
                    'latency_dispatch', 'latency_exec'
                ])

            latency_exec = float(end_t) - float(start_t)

            if created_t is None:
                created_unix = ''
                latency_dispatch = ''
                print(
                    "Aviso: created_at_server ausente; "
                    "latency_dispatch não será fabricada."
                )
            else:
                created_unix = f"{float(created_t):.7f}"
                latency_dispatch = f"{float(start_t) - float(created_t):.6f}"

            writer.writerow([
                EXPERIMENT_ID,
                datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
                action_data.get('task_uid'),
                action_data.get('id_task'),
                action_data.get('id_agent'),
                action_data.get('action'),
                created_unix,
                f"{float(start_t):.7f}",
                f"{float(end_t):.7f}",
                latency_dispatch,
                f"{latency_exec:.6f}",
            ])

    except Exception as e:
        print(f"Erro ao gravar task_latency_log.csv: {e}")


def log_system_throughput(task_success=True):
    """
    Registra o estado acumulado do throughput a cada evento terminal de tarefa.

    Campos:
    - experiment_id: identifica a execução/rodada atual (item 9/14
      da análise), para não misturar acumulados de execuções
      diferentes no mesmo CSV;
    - tasks_completed: total acumulado de conclusões com sucesso
      DENTRO DESTE experiment_id;
    - errors_count: total acumulado de erros/interrupções/timeouts
      DENTRO DESTE experiment_id;
    - tasks_per_minute: quantidade de conclusões bem-sucedidas ocorridas nos
      60 segundos anteriores ao evento atual (também restrito a este
      experiment_id).

    Correção da análise (item 14): antes, o acumulado era
    calculado sobre TODAS as linhas já existentes no CSV, mesmo
    de execuções anteriores - inflando os números de uma rodada
    nova com o histórico de rodadas antigas. Agora o cálculo só
    considera linhas cujo experiment_id é igual ao da execução
    atual.

    O cálculo é derivado do próprio CSV e não cria polling, retry ou atraso novo.
    """
    script_dir = os.path.dirname(os.path.abspath(__file__))
    perf_dir = os.path.join(script_dir, 'performance')
    os.makedirs(perf_dir, exist_ok=True)
    perf_path = os.path.join(perf_dir, 'system_throughput.csv')

    header = [
        'experiment_id', 'timestamp', 'tasks_completed',
        'errors_count', 'tasks_per_minute'
    ]

    now = datetime.now()
    previous_completed = 0
    previous_errors = 0
    successful_event_times = []

    try:
        if os.path.exists(perf_path) and os.path.getsize(perf_path) > 0:
            with open(perf_path, 'r', newline='', encoding='utf-8') as f:
                rows = list(csv.DictReader(f))

            # Só considera linhas do experimento ATUAL.
            rows = [
                row for row in rows
                if row.get('experiment_id') == EXPERIMENT_ID
            ]

            last_completed = 0
            for row in rows:
                try:
                    completed = int(float(row.get('tasks_completed', 0) or 0))
                    errors = int(float(row.get('errors_count', 0) or 0))

                    # Uma elevação do acumulado identifica uma conclusão bem-sucedida.
                    if completed > last_completed:
                        ts = row.get('timestamp', '')
                        try:
                            successful_event_times.append(
                                datetime.strptime(ts, "%Y-%m-%d %H:%M:%S.%f")
                            )
                        except ValueError:
                            try:
                                successful_event_times.append(
                                    datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
                                )
                            except ValueError:
                                pass

                    last_completed = completed
                    previous_completed = completed
                    previous_errors = errors
                except (TypeError, ValueError):
                    continue

        tasks_completed = previous_completed + (1 if task_success else 0)
        errors_count = previous_errors + (0 if task_success else 1)

        if task_success:
            successful_event_times.append(now)

        tasks_per_minute = sum(
            1 for event_time in successful_event_times
            if 0 <= (now - event_time).total_seconds() <= 60
        )

        file_has_content = os.path.exists(perf_path) and os.path.getsize(perf_path) > 0
        with open(perf_path, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            if not file_has_content:
                writer.writerow(header)

            writer.writerow([
                EXPERIMENT_ID,
                now.strftime("%Y-%m-%d %H:%M:%S.%f"),
                tasks_completed,
                errors_count,
                tasks_per_minute,
            ])

    except Exception as e:
        print(f"Erro ao gravar system_throughput.csv: {e}")
