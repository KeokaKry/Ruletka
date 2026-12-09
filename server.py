"""
Сигнальный сервер для WebRTC-рулетки.

Продакшн-доработки:
- TLS/WSS прямо в сервере (CERTFILE/KEYFILE) — камеры работают без reverse-proxy;
- лимиты размера и частоты сообщений, ограничение числа подключений;
- таймаут ожидания пары + heartbeat ping/pong для «мёртвых» соединений;
- CORS / белый список Origin;
- health/liveness/metrics (/healthz, /readyz, /metrics в формате Prometheus);
- structured logging (JSON), graceful shutdown по SIGTERM/SIGINT;
- статические файлы отдаются через add_static (sendfile + кэш).
"""

import asyncio
import json
import logging
import os
import signal
import sys
import time
from collections import deque

import websockets
from aiohttp import web

# ---------------------------------------------------------------------------
# Конфигурация (переменные окружения)
# ---------------------------------------------------------------------------
def _env_bool(name, default=False):
    return os.environ.get(name, str(default)).lower() in ("1", "true", "yes", "on")

def _env_int(name, default):
    try:
        return int(os.environ[name])
    except (KeyError, ValueError):
        return default

WS_HOST = os.environ.get("WS_HOST", "0.0.0.0")
WS_PORT = _env_int("WS_PORT", 8765)
HTTP_HOST = os.environ.get("HTTP_HOST", "0.0.0.0")
HTTP_PORT = _env_int("HTTP_PORT", 8080)
STATIC_DIR = os.environ.get("STATIC_DIR", os.path.dirname(os.path.abspath(__file__)))

# TLS: если заданы сертификаты, WebSocket поднимается как wss://
CERTFILE = os.environ.get("CERTFILE", "")
KEYFILE = os.environ.get("KEYFILE", "")

MAX_CONNECTIONS = _env_int("MAX_CONNECTIONS", 2000)   # предел одновременных клиентов
MAX_MESSAGE_SIZE = _env_int("MAX_MESSAGE_SIZE", 64 * 1024)  # байт; SDP обычно ~10-20 КБ
RATE_LIMIT_COUNT = _env_int("RATE_LIMIT_COUNT", 60)   # сообщений...
RATE_LIMIT_WINDOW = _env_int("RATE_LIMIT_WINDOW", 10)  # ...за окно в секундах
MATCH_TIMEOUT = _env_int("MATCH_TIMEOUT", 60)          # секунд в очереди до timeout
HEARTBEAT_INTERVAL = _env_int("HEARTBEAT_INTERVAL", 30)
ALLOWED_ORIGINS = [o for o in os.environ.get("ALLOWED_ORIGINS", "").split(",") if o]
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")
LOG_JSON = _env_bool("LOG_JSON", True)

# ---------------------------------------------------------------------------
# Логирование
# ---------------------------------------------------------------------------
class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "msg": record.getMessage(),
        }, ensure_ascii=False)

logger = logging.getLogger("webrtc-roulette")
_handler = logging.StreamHandler(sys.stdout)
_handler.setFormatter(JsonFormatter() if LOG_JSON else
                      logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
logger.addHandler(_handler)
logger.setLevel(LOG_LEVEL.upper())

# ---------------------------------------------------------------------------
# Состояние
# ---------------------------------------------------------------------------
START_TIME = time.monotonic()

# Очередь ожидания (FIFO): id пользователей, которые ищут собеседника
waiting_queue = deque()

# Кто сейчас подключён: id -> WebSocket
clients = {}

# Хранилище пар: id -> id собеседника
pairs = {}

# Метрики
stats = {
    "connections_total": 0,      # всего регистраций за аптайм
    "messages_total": 0,         # всего обработанных WS-сообщений
    "matches_total": 0,          # всего successful сведений пар
    "rate_limited_total": 0,     # сколько раз включался rate limit
    "rejected_total": 0,         # отклонённые подключения/сообщения
}

_metrics_lock = asyncio.Lock()

async def inc(metric, value=1):
    async with _metrics_lock:
        stats[metric] += value

# ---------------------------------------------------------------------------
# Утилиты
# ---------------------------------------------------------------------------
async def send(ws, payload):
    """Безопасная отправка JSON-сообщения."""
    try:
        await ws.send(json.dumps(payload))
    except websockets.exceptions.ConnectionClosed:
        pass


class RateLimiter:
    """Скользящее окно: не более RATE_LIMIT_COUNT сообщений за RATE_LIMIT_WINDOW сек."""

    def __init__(self):
        self._timestamps = deque()

    def allow(self):
        now = time.monotonic()
        while self._timestamps and now - self._timestamps[0] > RATE_LIMIT_WINDOW:
            self._timestamps.popleft()
        if len(self._timestamps) >= RATE_LIMIT_COUNT:
            return False
        self._timestamps.append(now)
        return True


async def try_match():
    """Соединяем двух первых живых пользователей из очереди (строгий FIFO)."""
    while len(waiting_queue) >= 2:
        a = waiting_queue.popleft()
        ws_a = clients.get(a)
        if ws_a is None:
            continue  # отключился, пока ждал

        # ищем второго живого
        b = None
        while waiting_queue:
            candidate = waiting_queue.popleft()
            if clients.get(candidate) is not None:
                b = candidate
                break
        if b is None:
            waiting_queue.appendleft(a)  # живой пары нет — возвращаем первого
            return

        pairs[a] = b
        pairs[b] = a
        enqueue_time.pop(a, None)
        enqueue_time.pop(b, None)

        await send(ws_a, {"type": "matched", "peer_id": b})
        await send(clients[b], {"type": "matched", "peer_id": a})
        await inc("matches_total")
        logger.info(f"Соединены: {a} <-> {b}")


# Когда пользователь попал в очередь (для MATCH_TIMEOUT)
enqueue_time = {}


def leave_pair(user_id):
    """Убирает пользователя из пары и уведомляет собеседника."""
    peer_id = pairs.pop(user_id, None)
    if peer_id:
        pairs.pop(peer_id, None)
        peer_ws = clients.get(peer_id)
        if peer_ws:
            asyncio.ensure_future(send(peer_ws, {"type": "peer-left"}))
            logger.info(f"Собеседник {user_id} ушёл, уведомлён {peer_id}")


def join_queue(user_id):
    if user_id not in waiting_queue:
        waiting_queue.append(user_id)
        enqueue_time[user_id] = time.monotonic()


async def queue_timeout_loop():
    """Фоновая задача: выгоняем из очереди тех, кто ждёт пару дольше MATCH_TIMEOUT."""
    while True:
        await asyncio.sleep(5)
        now = time.monotonic()
        expired = [uid for uid, ts in list(enqueue_time.items())
                   if now - ts > MATCH_TIMEOUT]
        for uid in expired:
            enqueue_time.pop(uid, None)
            try:
                waiting_queue.remove(uid)
            except ValueError:
                pass
            ws = clients.get(uid)
            if ws:
                await send(ws, {"type": "timeout",
                                "message": "Собеседник не найден, попробуйте ещё раз"})


async def heartbeat_loop():
    """Пингуем всех клиентов; не ответившие соединение будут закрыты websockets."""
    while True:
        await asyncio.sleep(HEARTBEAT_INTERVAL)
        for ws in list(clients.values()):
            try:
                pong = await ws.ping()
                asyncio.ensure_future(asyncio.wait_for(pong, timeout=10))
            except Exception:
                pass


def check_origin(origin):
    """Белый список Origin (если задан ALLOWED_ORIGINS)."""
    if not ALLOWED_ORIGINS:
        return True
    return origin in ALLOWED_ORIGINS


async def handler(websocket, path=None):
    """Обработчик одного WebSocket-подключения."""
    user_id = None
    limiter = RateLimiter()

    try:
        # --- Защита от перегрузки: лимит одновременных подключений ---
        if len(clients) >= MAX_CONNECTIONS:
            await inc("rejected_total")
            await send(websocket, {"type": "error", "message": "Сервер перегружен, попробуйте позже"})
            await websocket.close(code=1013, reason="server busy")
            return

        # --- Проверка Origin (защита от CSRF/скриптов с чужих сайтов) ---
        origin = getattr(websocket, "origin", None)
        if origin and not check_origin(origin):
            await inc("rejected_total")
            logger.warning(f"Отклонён подключение с origin: {origin}")
            await websocket.close(code=1008, reason="origin not allowed")
            return

        # Первое сообщение — регистрация
        message = await asyncio.wait_for(websocket.recv(), timeout=10)
        try:
            data = json.loads(message)
        except json.JSONDecodeError:
            await send(websocket, {"type": "error", "message": "Некорректный JSON"})
            return

        if not isinstance(data, dict) or data.get("type") != "register":
            await send(websocket, {"type": "error", "message": "Ожидалось сообщение register"})
            return

        user_id = data.get("id")
        if not user_id or not isinstance(user_id, str) or len(user_id) > 64:
            await send(websocket, {"type": "error", "message": "Отсутствует корректный id"})
            return

        # Защита от дублирования id: старое соединение закрываем
        old_ws = clients.get(user_id)
        if old_ws is not None:
            await send(old_ws, {"type": "error", "message": "Такой id уже используется, соединение закрыто"})
            await old_ws.close(code=4000, reason="duplicate id")
            if user_id in pairs:
                leave_pair(user_id)
            try:
                waiting_queue.remove(user_id)
            except ValueError:
                pass
            enqueue_time.pop(user_id, None)

        clients[user_id] = websocket
        await inc("connections_total")
        join_queue(user_id)
        await send(websocket, {"type": "registered", "id": user_id})
        logger.info(f"Пользователь {user_id} зарегистрирован. Ждут в очереди: {len(waiting_queue)}")

        await try_match()

        # Основной цикл: пересылаем сообщения собеседнику
        async for message in websocket:
            await inc("messages_total")

            # --- Rate limit: защита от флуда ICE-кандидатами и пр. ---
            if not limiter.allow():
                await inc("rate_limited_total")
                await send(websocket, {"type": "error", "message": "Слишком много сообщений"})
                continue

            try:
                data = json.loads(message)
            except json.JSONDecodeError:
                await send(websocket, {"type": "error", "message": "Некорректный JSON"})
                continue

            if not isinstance(data, dict):
                continue

            msg_type = data.get("type")

            if msg_type == "next":
                # Пользователь просит нового собеседника
                leave_pair(user_id)
                join_queue(user_id)
                await send(websocket, {"type": "waiting"})
                logger.info(f"Пользователь {user_id} ищет нового собеседника")
                await try_match()

            elif msg_type in ("offer", "answer", "ice-candidate"):
                target_id = data.get("target")
                # Маршрутизируем строго через pairs: клиент НЕ может отправить
                # сообщение произвольному пользователю — только своему собеседнику
                peer_id = pairs.get(user_id)
                if peer_id is None:
                    await send(websocket, {"type": "error", "message": "Нет активного собеседника"})
                    continue
                if target_id is not None and target_id != peer_id:
                    await inc("rejected_total")
                    logger.warning(f"{user_id} пытался отправить {msg_type} не собеседнику ({target_id})")
                    continue
                target_ws = clients.get(peer_id)
                if target_ws:
                    try:
                        await target_ws.send(json.dumps(data))
                    except websockets.exceptions.ConnectionClosed:
                        pass
                else:
                    await send(websocket, {"type": "error", "message": "Собеседник недоступен"})

            # Неизвестные типы молча игнорируем (расширяемость протокола)

    except asyncio.TimeoutError:
        logger.info(f"Пользователь {user_id} не прислал register за 10с")
    except websockets.exceptions.ConnectionClosed:
        logger.info(f"Пользователь {user_id} отключился")
    finally:
        if user_id:
            # Удаляем только если в clients записан именно этот сокет
            if clients.get(user_id) is websocket:
                clients.pop(user_id, None)
                try:
                    waiting_queue.remove(user_id)
                except ValueError:
                    pass
                enqueue_time.pop(user_id, None)
                leave_pair(user_id)
                logger.info(f"Пользователь {user_id} удалён из списков. Online: {len(clients)}")


async def start_http_server():
    """HTTP: раздача клиента + /healthz, /readyz, /metrics (Prometheus)."""
    app = web.Application()

    async def index(request):
        path = os.path.join(STATIC_DIR, "index.html")
        if not os.path.exists(path):
            return web.Response(status=404, text="index.html не найден")
        with open(path, "r", encoding="utf-8") as f:
            return web.Response(text=f.read(), content_type="text/html", charset="utf-8")

    async def healthz(request):
        """Liveness: процесс жив."""
        return web.json_response({"status": "ok"})

    async def readyz(request):
        """Readiness: сервер принимает подключения."""
        return web.json_response({
            "status": "ok",
            "online": len(clients),
            "waiting": len(waiting_queue),
            "pairs": len(pairs) // 2,
        })

    async def metrics(request):
        """Метрики в экспортом формате Prometheus."""
        lines = [
            "# HELP roulette_uptime_seconds Server uptime",
            "# TYPE roulette_uptime_seconds gauge",
            f"roulette_uptime_seconds {time.monotonic() - START_TIME:.1f}",
            "# HELP roulette_online_users Currently connected users",
            "# TYPE roulette_online_users gauge",
            f"roulette_online_users {len(clients)}",
            "# HELP roulette_waiting_users Users in matchmaking queue",
            "# TYPE roulette_waiting_users gauge",
            f"roulette_waiting_users {len(waiting_queue)}",
            "# HELP roulette_active_pairs Number of active pairs",
            "# TYPE roulette_active_pairs gauge",
            f"roulette_active_pairs {len(pairs) // 2}",
            "# HELP roulette_connections_total Total registrations since start",
            "# TYPE roulette_connections_total counter",
            f"roulette_connections_total {stats['connections_total']}",
            "# HELP roulette_messages_total Total WS messages processed",
            "# TYPE roulette_messages_total counter",
            f"roulette_messages_total {stats['messages_total']}",
            "# HELP roulette_matches_total Total successful matches",
            "# TYPE roulette_matches_total counter",
            f"roulette_matches_total {stats['matches_total']}",
            "# HELP roulette_rate_limited_total Messages dropped by rate limiter",
            "# TYPE roulette_rate_limited_total counter",
            f"roulette_rate_limited_total {stats['rate_limited_total']}",
            "# HELP roulette_rejected_total Rejected connections/messages",
            "# TYPE roulette_rejected_total counter",
            f"roulette_rejected_total {stats['rejected_total']}",
        ]
        return web.Response(text="\n".join(lines) + "\n",
                            content_type="text/plain; version=0.0.4")

    app.router.add_get("/", index)
    app.router.add_get("/healthz", healthz)
    app.router.add_get("/readyz", readyz)
    app.router.add_get("/metrics", metrics)
    # Статика (favicon и пр.), если есть каталог static
    static_path = os.path.join(STATIC_DIR, "static")
    if os.path.isdir(static_path):
        app.router.add_static("/static", static_path)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, HTTP_HOST, HTTP_PORT)
    await site.start()
    logger.info(f"HTTP-сервер запущен на http://{HTTP_HOST}:{HTTP_PORT} (/healthz, /metrics)")
    return runner


def ssl_context_or_none():
    """Если заданы CERTFILE/KEYFILE — включаем wss:// прямо в сервере."""
    if CERTFILE and KEYFILE and os.path.exists(CERTFILE) and os.path.exists(KEYFILE):
        import ssl
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(CERTFILE, KEYFILE)
        return ctx
    return None


async def main():
    use_tls = ssl_context_or_none()
    scheme = "wss" if use_tls else "ws"
    logger.info(f"Сигнальный сервер запущен на {scheme}://{WS_HOST}:{WS_PORT}")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass  # Windows

    http_runner = await start_http_server()
    bg = [asyncio.ensure_future(queue_timeout_loop()),
          asyncio.ensure_future(heartbeat_loop())]

    try:
        async with websockets.serve(
            handler, WS_HOST, WS_PORT,
            ssl=use_tls,
            max_size=MAX_MESSAGE_SIZE,          # лимит размера сообщения
            ping_interval=HEARTBEAT_INTERVAL,   # встроенный heartbeat
            ping_timeout=10,
            compression="deflate",              # permessage-deflate — экономия трафика SDP
            origins=ALLOWED_ORIGINS or None,    # белый список Origin на уровне библиотеки
        ):
            await stop.wait()
    finally:
        logger.info("Останавливаемся: закрываем соединения...")
        for task in bg:
            task.cancel()
        for ws in list(clients.values()):
            try:
                await ws.close(code=1001, reason="server shutting down")
            except Exception:
                pass
        await http_runner.cleanup()
        logger.info("Сервер остановлен корректно")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Сервер остановлен")
