# detectar_ip.py
"""
Detecta o IP local desta máquina na rede atual - mesma técnica já
usada em server.py (função get_local_ip()): abre um socket UDP
"fake" para um IP externo conhecido (8.8.8.8), sem enviar dado
nenhum, só para o sistema operacional escolher qual interface de
rede local seria usada para alcançar a internet - e lê o IP dessa
interface.

Funciona em qualquer rede (Wi-Fi de casa, do trabalho, cabo, etc.)
sem precisar listar interfaces manualmente e sem depender de nenhum
pacote externo (só a biblioteca padrão do Python).

Imprime SÓ o IP em stdout (nada mais) - de propósito, para ser fácil
de capturar em scripts (subir_kafka.sh / subir_kafka.bat).
"""

import socket


def get_local_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
    except Exception:
        ip = "127.0.0.1"  # Fallback para localhost caso algo dê errado
    finally:
        s.close()
    return ip


if __name__ == "__main__":
    print(get_local_ip())
