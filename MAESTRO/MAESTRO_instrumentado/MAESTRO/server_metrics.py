import os
import csv
import time
from datetime import datetime
from flask import request, g

import definitions  # só para reaproveitar o EXPERIMENT_ID da execução atual


def get_perf_path(filename):
    """Retorna o caminho absoluto de um arquivo da pasta performance."""
    base_dir = os.path.dirname(os.path.abspath(__file__))
    perf_dir = os.path.join(base_dir, "performance")
    os.makedirs(perf_dir, exist_ok=True)
    return os.path.join(perf_dir, filename)


def _ensure_csv(filename, header):
    """Cria o CSV com cabeçalho caso ele ainda não exista ou esteja vazio."""
    path = get_perf_path(filename)
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        with open(path, "w", newline="", encoding="utf-8") as file:
            csv.writer(file).writerow(header)
    return path


def init_server_metrics():
    """Inicializa os arquivos de métricas observadas diretamente pelo servidor."""
    _ensure_csv(
        "server_routes_log.csv",
        [
            "experiment_id",
            "timestamp",
            "method",
            "endpoint",
            "status_code",
            "response_time_seconds",
            "request_size_bytes",
            "response_size_bytes",
        ],
    )

    _ensure_csv(
        "network_stability.csv",
        [
            "experiment_id",
            "timestamp",
            "endpoint",
            "method",
            "retry_count",
            "status_code",
            "error_message",
        ],
    )


def start_timer():
    """Marca o início do processamento de cada requisição HTTP."""
    g.start_time = time.perf_counter()


def log_request(response):
    """Registra método, endpoint, status, duração e volume da requisição/resposta."""
    end_time = time.perf_counter()
    start_time = getattr(g, "start_time", end_time)

    response_time = end_time - start_time
    request_size = request.content_length or 0
    response_size = response.calculate_content_length() or 0

    path = _ensure_csv(
        "server_routes_log.csv",
        [
            "experiment_id",
            "timestamp",
            "method",
            "endpoint",
            "status_code",
            "response_time_seconds",
            "request_size_bytes",
            "response_size_bytes",
        ],
    )

    with open(path, "a", newline="", encoding="utf-8") as file:
        csv.writer(file).writerow(
            [
                definitions.EXPERIMENT_ID,
                datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
                request.method,
                request.path,
                response.status_code,
                f"{response_time:.6f}",
                request_size,
                response_size,
            ]
        )

    return response


def log_network_stability(response):
    """
    Registra a estabilidade das interações HTTP observadas pelo servidor.

    IMPORTANTE:
    - retry_count permanece 0 porque o servidor não implementa retry automático;
    - não são criadas novas tentativas, portanto a instrumentação não altera o
      comportamento das estratégias de polling/backoff;
    - falhas de conexão que nem chegam ao servidor não podem ser observadas aqui.
    """
    path = _ensure_csv(
        "network_stability.csv",
        [
            "experiment_id",
            "timestamp",
            "endpoint",
            "method",
            "retry_count",
            "status_code",
            "error_message",
        ],
    )

    status_code = int(response.status_code)
    error_message = ""

    if status_code >= 400:
        error_message = response.status or f"HTTP {status_code}"

    with open(path, "a", newline="", encoding="utf-8") as file:
        csv.writer(file).writerow(
            [
                definitions.EXPERIMENT_ID,
                datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
                request.path,
                request.method,
                0,
                status_code,
                error_message,
            ]
        )

    return response
