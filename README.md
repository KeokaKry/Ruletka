# WebRTC Рулетка

Мини-приложение «видеорандом» на чистом WebRTC: Python-сервер сигнализации + HTML-клиент.
Готово к запуску в продакшене: TLS, лимиты, метрики, health-checks, Docker Compose с coturn (TURN).

## Быстрый старт (dev)

```bash
pip install -r requirements.txt
python server.py
```

- Клиент: **http://localhost:8080**
- Сигнальный WebSocket: **ws://localhost:8765**

Откройте страницу в двух вкладках, нажмите «Найти собеседника». Кнопка «Следующий»
переключает на нового собеседника без перезагрузки страницы.

## Продакшн-запуск

### Вариант 1 — Docker Compose (рекомендуется)

Вместе с приложением поднимается **coturn** (TURN-сервер) — без него часть пользователей
за симметричными NAT не соединится.

```bash
cp .env.example .env        # заполнить DOMAIN, PUBLIC_IP, TURN_SECRET, пути к TLS
docker compose up -d --build
```

Сертификаты (Let's Encrypt):

```bash
sudo certbot certonly --standalone -d roulette.example.com
mkdir -p certs && sudo cp /etc/letsencrypt/live/roulette.example.com/{fullchain,privkey}.pem certs/
```

При заданных `CERTFILE/KEYFILE` сервер сам поднимает **wss://** — reverse-proxy обязателен
только если хотите единый порт 443.

### Вариант 2 — голый процесс + nginx

nginx терминирует TLS и проксирует `/ws` на `127.0.0.1:8765` (обязательно с
`proxy_http_version 1.1; Upgrade/Connection headers`). Браузер требует HTTPS для доступа
к камере (кроме localhost).

### TURN: динамические креды (правильно)

Не хардкодьте логин/пароль TURN в клиенте! Coturn запускается с `--use-auth-secret`,
а сигнальный сервер должен выдавать пару `username = <timestamp>:<user_id>` и
`credential = base64(HMAC-SHA1(secret, username))` с TTL ~1 час. В демо TURN закомментирован
в `index.html` — добавьте endpoint `/turn-credentials` с этой логикой
(~10 строк на `hmac`/`hashlib`, см. документацию coturn «REST API credentials»).

## Конфигурация (env)

| Переменная          | По умолчанию | Описание                                        |
|---------------------|--------------|-------------------------------------------------|
| `WS_HOST`/`WS_PORT` | `0.0.0.0:8765` | Адрес WebSocket-сервера                        |
| `HTTP_HOST`/`HTTP_PORT` | `0.0.0.0:8080` | HTTP: клиент + служебные эндпоинты             |
| `CERTFILE`/`KEYFILE`| —            | TLS-сертификаты → сервер работает как wss://    |
| `MAX_CONNECTIONS`   | `2000`       | Лимит одновременных подключений (анти-DDoS)     |
| `MAX_MESSAGE_SIZE`  | `65536`      | Макс. размер WS-сообщения (байт)                |
| `RATE_LIMIT_COUNT` / `RATE_LIMIT_WINDOW` | `60`/`10` | Сообщений за окно на подключение   |
| `MATCH_TIMEOUT`     | `60`         | Секунд в очереди до события `timeout`           |
| `HEARTBEAT_INTERVAL`| `30`         | Период ping (обрыв «мёртвых» соединений)        |
| `ALLOWED_ORIGINS`   | — (все)      | Белый список Origin через запятую               |
| `STATIC_DIR`        | каталог скрипта | Откуда берётся `index.html`                   |
| `LOG_LEVEL` / `LOG_JSON` | `INFO` / `true` | JSON-логи в stdout (для ELK/Loki)         |

## Ops

- **Liveness:** `GET /healthz` → `{"status":"ok"}`
- **Readiness:** `GET /readyz` → онлайн/в очереди/в парах
- **Метрики Prometheus:** `GET /metrics` (`roulette_online_users`, `roulette_matches_total`,
  `roulette_rate_limited_total`, …) — дашборды Grafana и алерты.
- **Graceful shutdown:** по SIGTERM/SIGINT сервер уведомляет клиентов (code 1001) и корректно
  освобождает порты — безопасно для systemd/Kubernetes rolling update.
- Логи — структурированный JSON в stdout.

## Что реализовано

- Очередь FIFO, маршрутизация строго внутри пары (подмена `target` отклоняется);
- `peer-left`, `waiting`, `timeout`, `error` — полный набор событий для клиента;
- Rate limit, лимит подключений и размера сообщений, проверка Origin;
- Heartbeat ping/pong + автопереподключение клиента с экспоненциальным backoff;
- Буферизация ICE-кандидатов, детерминированный выбор initiator (без glare);
- Dockerfile (non-root, HEALTHCHECK) и docker-compose.yml с coturn.

## Чек-лист перед релизом

- [ ] Домен + TLS-сертификат (certbot), включён wss://
- [ ] Coturn с `--use-auth-secret`, выдача динамических кредитов с сервера
- [ ] `ALLOWED_ORIGINS` ограничен вашим доменом
- [ ] Модерация/жалобы (для публичного видеочата это юридически обязательно во многих юрисдикциях)
- [ ] Алерты по /metrics (online, rate_limited, rejected)
- [ ] Секреты (.env) не в git; бэкап конфигурации
