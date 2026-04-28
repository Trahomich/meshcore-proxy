# MeshCore Proxy

HTTP/WebSocket прокси для MeshCore ноды. Подключается к устройству по TCP (WiFi) и предоставляет REST API + WebSocket для множественного подключения клиентов.

## Запуск

```bash
cp .env.example .env
docker compose up -d --build
```

API доступно на `http://localhost:5001`, Swagger UI — `/docs`.

## Конфигурация

`config.yaml`:

```yaml
device:
  host: "192.168.99.21"  # IP адрес MeshCore ноды
  port: 5000             # TCP порт companion protocol
server:
  host: "0.0.0.0"
  port: 5001
logging:
  level: INFO
```

## API

### WebSocket `/ws/events`

Все подключённые клиенты в реальном времени получают события:
- `message_received` — личное сообщение
- `channel_message_received` — сообщение в канал
- `advert_received` — новый анонс контакта
- `contact_path_updated`, `contact_deleted`, `contacts_full`
- `send_confirmed` — подтверждение доставки
- `login_success`, `login_fail`
- `status_response`, `telemetry_response`
- `binary_response`, `control_data`, `path_discovery_response`
- `connection_status` — статус подключения к ноде

Через WS можно отправлять команды: `ping`, `get_recent_events`, `get_contacts`, `send_message`, `send_channel_message`.

### Node `/api/node`

| Метод | Endpoint | Описание |
|---|---|---|
| GET | `/info` | Информация об узле |
| GET | `/health` | Статус прокси |
| GET | `/time` | Время устройства |
| PUT | `/time` | Установить текущее время |
| GET | `/battery` | Батарея (mV) и хранилище (KB) |
| GET | `/stats?stats_type=0\|1\|2` | Статистика (core/radio/packets) |
| POST | `/advertise` | Отправить анонс |
| POST | `/name` | Установить имя ноды |
| PUT | `/latlon` | Установить GPS координаты |
| PUT | `/radio-params` | Частота, bandwidth, SF, CR |
| PUT | `/tx-power` | Мощность передачи (dBm) |
| PUT | `/tuning-params` | RX window, advert interval (ms) |
| GET/PUT | `/custom-vars` | Пользовательские переменные |
| GET/PUT | `/autoadd-config` | Конфиг автодобавления контактов |
| PUT | `/path-hash-mode` | Режим хеша путей (0/1/2) |
| PUT | `/other-params` | manual_add, telemetry, loc_policy, multi_acks |
| GET | `/export-key` | Экспорт приватного ключа (hex) |
| PUT | `/flood-scope` | Установить/очистить flood scope |

### Messages `/api/messages`

| Метод | Endpoint | Описание |
|---|---|---|
| POST | `/send` | Отправить личное сообщение |
| POST | `/send-channel` | Отправить в канал |

### Contacts `/api/contacts`

| Метод | Endpoint | Описание |
|---|---|---|
| GET | `/` | Список контактов |
| GET | `/{key}` | Контакт по public key |
| DELETE | `/{key}` | Удалить контакт |
| POST | `/refresh` | Обновить с устройства |
| POST | `/import` | Импорт контакта (raw hex) |
| POST | `/{key}/reset-path` | Сбросить путь |
| GET | `/{key}/advert-path` | Получить путь анонса |
| POST | `/{key}/share` | Поделиться контактом |
| POST | `/{key}/login` | Авторизация на ноде |
| POST | `/{key}/logout` | Выход |
| POST | `/{key}/status` | Запрос статуса |
| POST | `/{key}/telemetry` | Запрос телеметрии |
| POST | `/{key}/path-discovery` | Поиск пути |
| POST | `/{key}/binary-req` | Бинарный запрос |

### Channels `/api/channels`

| Метод | Endpoint | Описание |
|---|---|---|
| GET | `/` | Список каналов |
| GET | `/{idx}` | Канал по индексу |
| PUT | `/{idx}` | Установить канал (name + secret) |

## Принцип работы

Прокси подключается по TCP к MeshCore ноде (companion frame protocol) и выступает мостом между mesh-сетью и HTTP/WebSocket клиентами. Несколько клиентов могут одновременно отправлять и получать сообщения через единое соединение с нодой.

## Лицензия

MIT License. См. [LICENSE](LICENSE).
