# microfone_produtor.py
"""
============================================================
PRODUTOR VIA MICROFONE - TESTE DE PONTA A PONTA (voz real)
============================================================

Grava do microfone desta máquina, transcreve a fala, e publica a
solicitação DIRETO no Kafka - simulando um robô/IoT com microfone
que ouviu uma pessoa e está retransmitindo o pedido dela (mesmo
padrão canal='kafka_relay' + relayed_by_agent já usado pelo método
publicar_solicitacao_humana() dos simuladores).

Diferente do telegram_bot.py (que recebe áudio já gravado pelo app
do Telegram e fala REST com o servidor), este script grava o áudio
NA HORA, deste computador, e fala Kafka DIRETO - é o cenário "outro
computador com microfone agindo como produtor".

DEPENDÊNCIAS (além das já usadas no projeto):
    pip install SpeechRecognition pyaudio requests kafka-python

    No Windows, se "pip install pyaudio" falhar (é comum, por
    faltar as ferramentas de compilação do Visual C++), tente:
        pip install pipwin
        pipwin install pyaudio

------------------------------------------------------------
CONFIGURAÇÃO (variáveis de ambiente ou flags de linha de comando)
------------------------------------------------------------
MAESTRO_KAFKA_BOOTSTRAP_SERVERS / --kafka (opcional, default
    localhost:9092) - endereço do broker Kafka do servidor MAESTRO.

OPENAI_API_KEY / --openai-key (opcional) - se definida, usa a API
    de transcrição da OpenAI (Whisper, melhor qualidade). Se não
    definida, cai automaticamente no reconhecedor gratuito do
    Google (via SpeechRecognition, sem precisar de chave nenhuma) -
    ótimo para um teste rápido, mas com qualidade/limite menores.

Uso (um pedido só, grava e sai):
    python microfone_produtor.py

Uso (fica ouvindo e publicando repetidamente, até Ctrl+C):
    python microfone_produtor.py --loop

Uso apontando para outra máquina:
    python microfone_produtor.py --kafka IP_DO_SERVIDOR:9092

Identificando o "dispositivo" que está fazendo a ponte (aparece em
relayed_by_agent / relayed_by_agent_label na solicitação):
    python microfone_produtor.py --device-id 999 --device-label "Microfone de teste (notebook Felipe)"

Se você já souber quem está falando, pode informar direto (pula a
resolução por nome do lado do servidor):
    python microfone_produtor.py --nome Felipe
    python microfone_produtor.py --id-agent 36
"""

import json
import os
import sys
import time
import uuid

import requests

from kafka import KafkaProducer
from kafka.errors import KafkaError

try:
    import speech_recognition as sr
except ImportError:
    print(
        "Biblioteca 'SpeechRecognition' não encontrada.\n"
        "Instale com: pip install SpeechRecognition pyaudio\n"
        "(no Windows, se 'pyaudio' falhar: pip install pipwin && "
        "pipwin install pyaudio)"
    )
    sys.exit(1)

# ============================================================
# CONFIGURAÇÃO
# ============================================================

DEFAULT_KAFKA_BOOTSTRAP = "localhost:9092"
DEFAULT_DEVICE_ID = None
DEFAULT_DEVICE_LABEL = "Microfone de teste (dispositivo avulso)"

TOPIC_AGENT_REQUESTS = "maestro.agent.requests"
KAFKA_API_VERSION = (2, 8, 0)


def _resolve_arg(flag, env_var, default=None):
    args = sys.argv[1:]
    for i, arg in enumerate(args):
        if arg == flag and i + 1 < len(args):
            return args[i + 1]
        if arg.startswith(flag + "="):
            return arg.split("=", 1)[1]
    return os.environ.get(env_var, default)


def resolve_kafka_bootstrap():
    return _resolve_arg(
        "--kafka", "MAESTRO_KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_BOOTSTRAP
    ).rstrip("/")


def resolve_openai_key():
    return _resolve_arg("--openai-key", "OPENAI_API_KEY")


def resolve_device_id():
    valor = _resolve_arg("--device-id", "MAESTRO_DEVICE_ID", DEFAULT_DEVICE_ID)
    return int(valor) if valor is not None else None


def resolve_device_label():
    return _resolve_arg("--device-label", "MAESTRO_DEVICE_LABEL", DEFAULT_DEVICE_LABEL)


def resolve_nome_informado():
    return _resolve_arg("--nome", "", None)


def resolve_id_agent_pessoa():
    valor = _resolve_arg("--id-agent", "", None)
    return int(valor) if valor is not None else None


def loop_ativo():
    return "--loop" in sys.argv[1:]


KAFKA_BOOTSTRAP = resolve_kafka_bootstrap()
OPENAI_API_KEY = resolve_openai_key()
DEVICE_ID = resolve_device_id()
DEVICE_LABEL = resolve_device_label()
NOME_INFORMADO = resolve_nome_informado()
ID_AGENT_PESSOA = resolve_id_agent_pessoa()


# ============================================================
# GRAVAÇÃO DO MICROFONE
# ============================================================

def gravar_e_obter_wav():
    """
    Grava uma frase do microfone padrão desta máquina, com detecção
    automática de início/fim de fala (não precisa apertar nada
    durante a gravação - só falar). Retorna os bytes do áudio em
    WAV, prontos para transcrição.
    """
    reconhecedor = sr.Recognizer()

    with sr.Microphone() as fonte:
        print("[MIC] Calibrando ruído ambiente (fique em silêncio por 1s)...")
        reconhecedor.adjust_for_ambient_noise(fonte, duration=1)

        print("[MIC] Pode falar agora...")
        audio = reconhecedor.listen(fonte)

    print("[MIC] Gravação capturada.")
    return audio.get_wav_data()


# ============================================================
# TRANSCRIÇÃO (Whisper da OpenAI, com fallback gratuito)
# ============================================================

def transcrever(wav_bytes):
    """
    Tenta transcrever via API da OpenAI (Whisper, melhor qualidade)
    se OPENAI_API_KEY estiver configurada; caso contrário, cai no
    reconhecedor gratuito do Google (via SpeechRecognition, sem
    precisar de chave) - ótimo para um teste rápido.
    """
    if OPENAI_API_KEY:
        return _transcrever_openai(wav_bytes)
    return _transcrever_google_gratuito(wav_bytes)


def _transcrever_openai(wav_bytes):
    try:
        r = requests.post(
            "https://api.openai.com/v1/audio/transcriptions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}"},
            files={"file": ("audio.wav", wav_bytes, "audio/wav")},
            data={"model": "whisper-1", "language": "pt"},
            timeout=60,
        )
        if r.status_code == 200:
            return r.json().get("text", "").strip()
        print(f"[TRANSCRIÇÃO] Falha na API da OpenAI (status {r.status_code}): {r.text}")
        return None
    except requests.RequestException as e:
        print(f"[TRANSCRIÇÃO] Erro ao chamar a API da OpenAI: {e}")
        return None


def _transcrever_google_gratuito(wav_bytes):
    reconhecedor = sr.Recognizer()
    audio = sr.AudioData(
        wav_bytes[44:],  # pula o cabeçalho WAV de 44 bytes
        sample_rate=16000,
        sample_width=2,
    )
    # Nota: para ler os parâmetros reais do WAV (em vez de assumir
    # 16kHz/16bit), use sr.AudioFile a partir dos bytes - mantido
    # simples aqui de propósito. Se a transcrição sair estranha,
    # prefira configurar OPENAI_API_KEY para usar o Whisper.
    try:
        return reconhecedor.recognize_google(audio, language="pt-BR")
    except sr.UnknownValueError:
        print("[TRANSCRIÇÃO] Não entendi o áudio (Google não reconheceu nada).")
        return None
    except sr.RequestError as e:
        print(f"[TRANSCRIÇÃO] Erro ao chamar o reconhecedor gratuito do Google: {e}")
        return None


# ============================================================
# PUBLICAÇÃO NO KAFKA (canal='kafka_relay', mesmo padrão dos robôs)
# ============================================================

_producer = None


def get_producer():
    global _producer
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            api_version=KAFKA_API_VERSION,
            request_timeout_ms=10000,
            max_block_ms=10000,
        )
    return _producer


def publicar_pedido_humano(texto):
    payload = {
        "event": "agent_request",
        "request_uid": str(uuid.uuid4()),
        "origem": "human_voice",
        "id_agent": ID_AGENT_PESSOA,
        "nome_informado": NOME_INFORMADO,
        "position": None,
        "canal": "kafka_relay",
        "relayed_by_agent": DEVICE_ID,
        "relayed_by_agent_label": DEVICE_LABEL,
        "natural_language": True,
        "conteudo": {"texto": texto},
        "created_at": time.time(),
    }
    try:
        producer = get_producer()
        future = producer.send(TOPIC_AGENT_REQUESTS, value=payload)
        future.get(timeout=10)
        print(
            f"[KAFKA] Publicado em '{TOPIC_AGENT_REQUESTS}' "
            f"(request_uid={payload['request_uid']})."
        )
        return True
    except KafkaError as e:
        print(f"[KAFKA] Falha ao publicar: {e}")
        return False
    except Exception as e:
        print(f"[KAFKA] Erro inesperado ao publicar: {e}")
        return False


# ============================================================
# LOOP PRINCIPAL
# ============================================================

def ciclo_unico():
    wav_bytes = gravar_e_obter_wav()

    print("[TRANSCRIÇÃO] Transcrevendo...")
    texto = transcrever(wav_bytes)

    if not texto:
        print("[TRANSCRIÇÃO] Não foi possível obter texto - nada publicado.")
        return

    print(f'[TRANSCRIÇÃO] Texto: "{texto}"')
    publicar_pedido_humano(texto)


def main():
    print("=" * 72)
    print("PRODUTOR VIA MICROFONE - MAESTRO")
    print("=" * 72)
    print(f"Kafka bootstrap: {KAFKA_BOOTSTRAP}")
    print(
        "Transcrição: "
        + ("OpenAI Whisper (API)" if OPENAI_API_KEY else "Google gratuito (sem chave)")
    )
    print(f"Dispositivo-ponte: id={DEVICE_ID} | label={DEVICE_LABEL!r}")
    if NOME_INFORMADO:
        print(f"Nome informado (fixo para este teste): {NOME_INFORMADO}")
    if ID_AGENT_PESSOA is not None:
        print(f"id_agent da pessoa (fixo para este teste): {ID_AGENT_PESSOA}")
    print("=" * 72)

    if loop_ativo():
        print("Modo contínuo (--loop) - Ctrl+C para parar.\n")
        try:
            while True:
                ciclo_unico()
                print("\n" + "-" * 72 + "\n")
        except KeyboardInterrupt:
            print("\nEncerrado pelo usuário.")
    else:
        ciclo_unico()


if __name__ == "__main__":
    main()
