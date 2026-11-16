# logger.py
import logging

# Configuração do logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class RequestLogger:
    def __init__(self, app):
        self.app = app

    def __call__(self, environ, start_response):
        # Registra o método e a URL da requisição
        method = environ.get('REQUEST_METHOD')
        path = environ.get('PATH_INFO')
        logging.info(f"Recebida requisição: {method} na URL: {path}")
        
        return self.app(environ, start_response)
