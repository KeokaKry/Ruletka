"""
Сигнальный сервер для WebRTC-рулетки.

Доработанная версия:
- HTTP-раздача клиентской части (index.html), чтобы не нужен был отдельный сервер;
- очередь ожидания FIFO (collections.deque) вместо перебора словаря;
- словарь pairs используется для маршрутизации сообщений между собеседниками;
- уведомление собеседника об уходе (peer-left);
- обработка ошибок парсинга JSON, дублирования ID и отсутствующих полей;
- конфигурация через переменные окружения;
- поддержка нескольких подключений с одним id (старое соединение закрывается).
"""

import asyncio
import json
import os
from collections import deque

import websockets
from aiohttp import web

WS_HOST = os.environ.get("WS_HOST", "0.0.0.0")
WS_PORT = int(os.environ.get("WS_PORT", "8765"))
HTTP_HOST = os.environ.get("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8080"))
STATIC_DIR = os.environ.get("STATIC_DIR", os.path.dirname(os.path.abspath(__file__)))

# Очередь ожидания (FIFO): id пользователей, которые ищут собеседника
waiting_queue = deque()

# Кто сейчас подключён: id -> WebSocket
clients = {}

# Хранилище пар: id -> id собеседника
pairs = {}


async def send(ws, payload):
    """Безопасная отправка JSON-сообщения."""
    try:
        await ws.send(json.dumps(payload))
    except websockets.exceptions.ConnectionClosed:
        pass


async def try_match():
    """Соединяем двух первых пользователей из очереди (строгий FIFO)."""
    while len(waiting_queue) >= 2:
        a = waiting_queue.popleft()
        b = waiting_queue.popleft()
        ws_a, ws_b = clients.get(a), clients.get(b)

        # На случай гонки: пользователь мог отключиться, пока ждал в очереди
        if ws_a is None or ws_b is None:
            continue

        pairs[a] = b
        pairs[b] = a

        await send(ws_a, {"type": "matched", "peer_id": b})
        await send(ws_b, {"type": "matched", "peer_id": a})
        print(f"Соединены: {a} <-> {b}")


def leave_pair(user_id):
    """Убирает пользователя из пары и уведомляет собеседника."""
    peer_id = pairs.pop(user_id, None)
    if peer_id:
        pairs.pop(peer_id, None)
        peer_ws = clients.get(peer_id)
        if peer_ws:
            asyncio.ensure_future(send(peer_ws, {"type": "peer-left"}))
            print(f"Собеседник {user_id} ушёл, уведомлён {peer_id}")


async def handler(websocket):
    """Обработчик одного WebSocket-подключения."""
    user_id = None

    try:
        # Первое сообщение — регистрация
        message = await websocket.recv()
        try:
            data = json.loads(message)
        except json.JSONDecodeError:
            await send(websocket, {"type": "error", "message": "Некорректный JSON"})
            return

        if not isinstance(data, dict) or data.get("type") != "register":
            await send(websocket, {"type": "error", "message": "Ожидалось сообщение register"})
            return

        user_id = data.get("id")
        if not user_id or not isinstance(user_id, str):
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

        clients[user_id] = websocket
        waiting_queue.append(user_id)
        await send(websocket, {"type": "registered", "id": user_id})
        print(f"Пользователь {user_id} зарегистрирован. Ждут в очереди: {len(waiting_queue)}")

        await try_match()

        # Основной цикл: пересылаем сообщения собеседнику
        async for message in websocket:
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
                if user_id not in waiting_queue:
                    waiting_queue.append(user_id)
                await send(websocket, {"type": "waiting"})
                print(f"Пользователь {user_id} ищет нового собеседника")
                await try_match()

            elif msg_type in ("offer", "answer", "ice-candidate"):
                target_id = data.get("target")
                # Маршрутизируем через pairs; target используем как проверку
                peer_id = pairs.get(user_id)
                if peer_id and (target_id is None or target_id == peer_id):
                    target_id = peer_id
                if target_id and target_id in clients:
                    try:
                        await clients[target_id].send(json.dumps(data))
                    except websockets.exceptions.ConnectionClosed:
                        pass
                else:
                    await send(websocket, {"type": "error", "message": "Собеседник недоступен"})

    except websockets.exceptions.ConnectionClosed:
        print(f"Пользователь {user_id} отключился")
    finally:
        if user_id:
            # Удаляем только если в clients записан именно этот сокет
            if clients.get(user_id) is websocket:
                clients.pop(user_id, None)
                try:
                    waiting_queue.remove(user_id)
                except ValueError:
                    pass
                leave_pair(user_id)
                print(f"Пользователь {user_id} удалён из списков")


async def start_http_server():
    """Раздаёт index.html, чтобы клиент открывался по http://host:HTTP_PORT."""
    app = web.Application()

    async def index(request):
        path = os.path.join(STATIC_DIR, "index.html")
        if not os.path.exists(path):
            return web.Response(status=404, text="index.html не найден")
        with open(path, "r", encoding="utf-8") as f:
            return web.Response(text=f.read(), content_type="text/html", charset="utf-8")

    app.router.add_get("/", index)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, HTTP_HOST, HTTP_PORT)
    await site.start()
    print(f"HTTP-сервер запущен на http://{HTTP_HOST}:{HTTP_PORT}")
    return runner


async def main():
    print(f"Сигнальный сервер запущен на ws://{WS_HOST}:{WS_PORT}")
    http_runner = await start_http_server()
    try:
        async with websockets.serve(handler, WS_HOST, WS_PORT):
            await asyncio.Future()  # работать вечно
    finally:
        await http_runner.cleanup()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Сервер остановлен")
