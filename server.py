import asyncio
import websockets
import json

# Хранилище: кто сейчас ждёт собеседника
# Ключ — id пользователя, значение — его WebSocket-соединение
waiting_users = {}

# Хранилище пар: кто с кем сейчас разговаривает
# Ключ — id пользователя, значение — id собеседника
pairs = {}

async def handler(websocket):
    """
    Эта функция вызывается при каждом новом подключении.
    """
    user_id = None
    
    try:
        # Ждём первое сообщение — это регистрация пользователя
        # Браузер отправит: {"type": "register", "id": "user123"}
        message = await websocket.recv()
        data = json.loads(message)
        
        if data["type"] == "register":
            user_id = data["id"]
            waiting_users[user_id] = websocket
            print(f"Пользователь {user_id} зарегистрирован. Ждущих: {len(waiting_users)}")
            
            # Пытаемся найти собеседника
            await try_match(user_id)
        
        # Бесконечный цикл: принимаем сообщения и пересылаем собеседнику
        async for message in websocket:
            data = json.loads(message)
            
            # Если это сообщение для собеседника (offer, answer, или ICE-кандидат)
            if data["type"] in ["offer", "answer", "ice-candidate"]:
                target_id = data.get("target")  # кому адресовано
                
                if target_id and target_id in waiting_users:
                    # Пересылаем сообщение нужному браузеру
                    await waiting_users[target_id].send(json.dumps(data))
                    print(f"Переслано {data['type']} от {user_id} к {target_id}")
                    
    except websockets.exceptions.ConnectionClosed:
        print(f"Пользователь {user_id} отключился")
    finally:
        # Убираем пользователя из всех списков при отключении
        if user_id:
            waiting_users.pop(user_id, None)
            pairs.pop(user_id, None)
            # Если был в паре — сообщаем собеседнику
            # (в простой версии просто удаляем)

async def try_match(user_id):
    """
    Пытается найти собеседника для пользователя.
    Если кто-то уже ждёт — соединяем их.
    """
    # Ищем любого другого ждущего пользователя
    for other_id, other_ws in waiting_users.items():
        if other_id != user_id:
            # Нашли пару!
            pairs[user_id] = other_id
            pairs[other_id] = user_id
            
            # Удаляем обоих из очереди ожидания
            # (но оставляем в waiting_users, чтобы можно было пересылать сообщения)
            
            # Сообщаем обоим, что пара найдена
            await waiting_users[user_id].send(json.dumps({
                "type": "matched",
                "peer_id": other_id
            }))
            await waiting_users[other_id].send(json.dumps({
                "type": "matched",
                "peer_id": user_id
            }))
            
            print(f"Соединены: {user_id} <-> {other_id}")
            return
    
    # Никого не нашли — пользователь остаётся в очереди
    print(f"Пользователь {user_id} ждёт собеседника...")

async def main():
    print("Сигнальный сервер запущен на ws://0.0.0.0:8765")
    async with websockets.serve(handler, "0.0.0.0", 8765):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())