import requests
import json
import os

BASE_URL = 'http://127.0.0.1:8000'  # Substitua pelo IP ou nome de domínio do servidor

def get_agents():
    response = requests.get(f'{BASE_URL}/agents')
    if response.status_code == 200:
        return response.json()
    else:
        return response.json()

def get_agent_by_id(agent_id):
    response = requests.get(f'{BASE_URL}/agents/{agent_id}')
    if response.status_code == 200:
        return response.json()
    else:
        return response.json()

def get_agent_pose(agent_id):
    response = requests.get(f'{BASE_URL}/agents/{agent_id}/pose')
    if response.status_code == 200:
        return response.json()
    else:
        return response.json()

def update_agent_pose(agent_id, new_pose):
    response = requests.put(f'{BASE_URL}/agents/{agent_id}/pose', json=new_pose)
    if response.status_code == 200:
        return response.json()
    else:
        return response.json()

def delete_agent(agent_id):
    response = requests.delete(f'{BASE_URL}/agents/{agent_id}')
    if response.status_code == 200:
        return response.json()
    else:
        return response.json()

def send_telegram_message(message):
    payload = {"telegram": message}
    response = requests.post(f'{BASE_URL}/telegram', json=payload)
    if response.status_code == 200:
        return response.json()
    else:
        return response.json()

def main():
    while True:
        print("\nEscolha uma operação:")
        print("1. Consultar todos os agentes")
        print("2. Consultar agente por ID")
        print("3. Consultar pose de um agente")
        print("4. Atualizar pose de um agente")
        print("5. Deletar um agente")
        print("6. Enviar mensagem para Telegram")
        print("7. Sair")

        choice = input("Digite o número da operação desejada: ")

        if choice == '1':
            agents = get_agents()
            print("Agentes:", json.dumps(agents, indent=2))
        
        elif choice == '2':
            agent_id = int(input("Digite o ID do agente: "))
            agent = get_agent_by_id(agent_id)
            print(f"Agente {agent_id}:", json.dumps(agent, indent=2))
        
        elif choice == '3':
            agent_id = int(input("Digite o ID do agente para consultar a pose: "))
            pose = get_agent_pose(agent_id)
            print(f"Pose do agente {agent_id}:", json.dumps(pose, indent=2))
        
        elif choice == '4':
            agent_id = int(input("Digite o ID do agente para atualizar a pose: "))
            x = float(input("Digite o novo valor de x: "))
            y = float(input("Digite o novo valor de y: "))
            th = float(input("Digite o novo valor de th: "))
            new_pose = {"x": x, "y": y, "th": th}
            result = update_agent_pose(agent_id, new_pose)
            print(f"Atualização da pose do agente {agent_id}:", json.dumps(result, indent=2))
        
        elif choice == '5':
            agent_id = int(input("Digite o ID do agente para deletar: "))
            result = delete_agent(agent_id)
            print(f"Deleção do agente {agent_id}:", json.dumps(result, indent=2))
        
        elif choice == '6':
            message = input("Digite a mensagem para o Telegram: ")
            result = send_telegram_message(message)
            print("Resultado do envio para Telegram:", json.dumps(result, indent=2))
        
        elif choice == '7':
            print("Saindo...")
            break
        
        else:
            print("Opção inválida, por favor, tente novamente.")

if __name__ == '__main__':
    main()