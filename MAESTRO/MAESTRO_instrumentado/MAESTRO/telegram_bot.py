# telegram_bot.py
"""
============================================================
BOT DO TELEGRAM - INTERFACE HUMANA NATURAL PARA SOLICITAÇÕES
============================================================

Ponte entre o chat do Telegram e a rota POST /agentrequests do
servidor MAESTRO. A pessoa só conversa normalmente (texto ou
áudio) com o bot; ele identifica quem está falando pelo
id_telegram (comparado contra database/agents.json via
definitions.resolverAgentePorTelegram - identificação confiável,
sem depender da pessoa dizer o próprio nome) e publica a
solicitação sozinho, por trás dos panos.

DEPENDÊNCIAS (além das já usadas no projeto):
    pip install python-telegram-bot requests

------------------------------------------------------------
CONFIGURAÇÃO (variáveis de ambiente ou flags de linha de comando)
------------------------------------------------------------
TELEGRAM_BOT_TOKEN (obrigatório) - token dado pelo @BotFather ao
    criar o bot no Telegram (fluxo: /newbot no @BotFather).

MAESTRO_SERVER_URL (opcional, default http://127.0.0.1:8000) -
    endereço REST do servidor MAESTRO.

OPENAI_API_KEY (opcional) - só necessária para TRANSCREVER
    mensagens de voz (usa a API de transcrição da OpenAI, modelo
    whisper-1). Sem essa chave, o bot continua funcionando
    normalmente para texto - só recusa educadamente mensagens de
    voz, avisando que a transcrição não está configurada.

Uso:
    export TELEGRAM_BOT_TOKEN=123456789:ABCdef...
    export OPENAI_API_KEY=sk-...          # opcional, para voz
    python telegram_bot.py

    # ou apontando para um servidor em outra máquina:
    python telegram_bot.py --server http://IP_DO_SERVIDOR:8000
"""

import logging
import os
import sys
import tempfile

import requests

from telegram import Update
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("maestro-telegram-bot")

# ============================================================
# CONFIGURAÇÃO
# ============================================================

DEFAULT_SERVER_URL = "http://127.0.0.1:8000"
TIMEOUT = 15


def _resolve_arg(flag, env_var, default=None):
    args = sys.argv[1:]
    for i, arg in enumerate(args):
        if arg == flag and i + 1 < len(args):
            return args[i + 1]
        if arg.startswith(flag + "="):
            return arg.split("=", 1)[1]
    return os.environ.get(env_var, default)


def resolve_server_url():
    return _resolve_arg("--server", "MAESTRO_SERVER_URL", DEFAULT_SERVER_URL).rstrip("/")


def resolve_bot_token():
    return _resolve_arg("--token", "TELEGRAM_BOT_TOKEN")


def resolve_openai_key():
    return _resolve_arg("--openai-key", "OPENAI_API_KEY")


MAESTRO_SERVER_URL = resolve_server_url()
TELEGRAM_BOT_TOKEN = resolve_bot_token()
OPENAI_API_KEY = resolve_openai_key()


# ============================================================
# PONTE COM O SERVIDOR MAESTRO
# ============================================================

def publicar_solicitacao_humana(origem, id_telegram, texto):
    """
    Publica a solicitação via REST (POST /agentrequests). O
    servidor resolve id_telegram -> id_agent sozinho (ver
    definitions.resolverAgentePorTelegram) - o bot não precisa
    conhecer database/agents.json, só repassar o id_telegram bruto
    que o Telegram já entrega em toda mensagem.

    Retorna (sucesso: bool, request_uid: str|None).
    """
    payload = {
        "origem": origem,
        "id_telegram": id_telegram,
        "conteudo": {"texto": texto},
    }
    try:
        r = requests.post(
            f"{MAESTRO_SERVER_URL}/agentrequests", json=payload, timeout=TIMEOUT
        )
        if r.status_code == 200:
            return True, r.json().get("request_uid")
        logger.error(f"Servidor recusou a solicitação ({r.status_code}): {r.text}")
        return False, None
    except requests.RequestException as e:
        logger.error(f"Falha ao publicar solicitação no servidor: {e}")
        return False, None


def transcrever_audio(caminho_audio):
    """
    Transcreve um arquivo de áudio (.ogg, formato nativo de
    mensagens de voz do Telegram) usando a API de transcrição da
    OpenAI (modelo whisper-1). Retorna o texto, ou None se falhar
    ou se OPENAI_API_KEY não estiver configurada.
    """
    if not OPENAI_API_KEY:
        return None

    try:
        with open(caminho_audio, "rb") as arquivo:
            r = requests.post(
                "https://api.openai.com/v1/audio/transcriptions",
                headers={"Authorization": f"Bearer {OPENAI_API_KEY}"},
                files={"file": (os.path.basename(caminho_audio), arquivo, "audio/ogg")},
                data={"model": "whisper-1", "language": "pt"},
                timeout=60,
            )
        if r.status_code == 200:
            return r.json().get("text", "").strip()
        logger.error(f"Falha na transcrição (status {r.status_code}): {r.text}")
        return None
    except requests.RequestException as e:
        logger.error(f"Erro ao chamar a API de transcrição: {e}")
        return None


# ============================================================
# HANDLERS DO TELEGRAM
# ============================================================

async def handle_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Olá! Pode me pedir algo por texto ou por áudio - eu repasso "
        "para o sistema."
    )


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    texto = update.message.text
    id_telegram = update.message.from_user.id

    logger.info(f"[TEXTO] id_telegram={id_telegram} | texto={texto!r}")

    sucesso, request_uid = publicar_solicitacao_humana(
        "human_text", id_telegram, texto
    )

    if sucesso:
        await update.message.reply_text("Recebi seu pedido! 👍")
    else:
        await update.message.reply_text(
            "Não consegui registrar seu pedido agora - tente de novo em "
            "instantes."
        )


async def handle_voice(update: Update, context: ContextTypes.DEFAULT_TYPE):
    id_telegram = update.message.from_user.id

    if not OPENAI_API_KEY:
        await update.message.reply_text(
            "A transcrição de voz não está configurada neste bot no "
            "momento - pode me mandar o mesmo pedido por texto?"
        )
        return

    voice = update.message.voice
    tg_file = await context.bot.get_file(voice.file_id)

    with tempfile.NamedTemporaryFile(suffix=".ogg", delete=False) as tmp:
        caminho_audio = tmp.name

    try:
        await tg_file.download_to_drive(caminho_audio)
        texto = transcrever_audio(caminho_audio)
    finally:
        # Remove o áudio temporário de qualquer forma - não fica
        # nada gravado em disco além do tempo necessário para
        # transcrever.
        try:
            os.remove(caminho_audio)
        except OSError:
            pass

    if not texto:
        await update.message.reply_text(
            "Não consegui entender o áudio - pode tentar de novo, ou me "
            "mandar por texto?"
        )
        return

    logger.info(f"[VOZ] id_telegram={id_telegram} | transcrição={texto!r}")

    sucesso, request_uid = publicar_solicitacao_humana(
        "human_voice", id_telegram, texto
    )

    if sucesso:
        await update.message.reply_text(f'Entendi: "{texto}". Recebi seu pedido! 👍')
    else:
        await update.message.reply_text(
            "Entendi o áudio, mas não consegui registrar o pedido agora - "
            "tente de novo em instantes."
        )


# ============================================================
# MAIN
# ============================================================

def main():
    if not TELEGRAM_BOT_TOKEN:
        print(
            "Defina TELEGRAM_BOT_TOKEN (token do @BotFather) via variável "
            "de ambiente ou --token antes de rodar este bot."
        )
        sys.exit(1)

    app = Application.builder().token(TELEGRAM_BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", handle_start))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))
    app.add_handler(MessageHandler(filters.VOICE, handle_voice))

    print("=" * 72)
    print("BOT DO TELEGRAM - MAESTRO")
    print("=" * 72)
    print(f"Servidor MAESTRO (REST): {MAESTRO_SERVER_URL}")
    print(
        "Transcrição de voz: "
        + ("habilitada (OpenAI Whisper)" if OPENAI_API_KEY else "DESABILITADA (defina OPENAI_API_KEY para habilitar)")
    )
    print("Bot iniciado. Aguardando mensagens no Telegram...")
    print("=" * 72)

    app.run_polling()


if __name__ == "__main__":
    main()
