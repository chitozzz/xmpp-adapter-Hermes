# XMPP Platform Adapter для Hermes Agent

Плагин добавляет XMPP/Jabber поддержку в Hermes Agent. Работает с любым
XMPP-сервером: Snikket, Prosody, ejabberd, Openfire, и другими.

Использует [slixmpp](https://slixmpp.readthedocs.io/) — asyncio-native XMPP
библиотеку.

## Возможности

- 1:1 чаты (приватные сообщения)
- MUC — групповые чаты (Multi-User Chat, XEP-0045)
- Статус "онлайн" (presence)
- Индикатор печати (Chat State Notifications, XEP-0085)
- Service Discovery (XEP-0030)
- XMPP Ping для keepalive (XEP-0199)
- STARTTLS
- Автоопределение сервера из JID (SRV lookup)
- Ограничение пользователей по JID (allowlist)
- Доставка cron-задач через standalone sender
- Конвертация markdown → plain text

## Требования

- Hermes Agent (установленный и работающий)
- Python 3.11+ (входит в venv Hermes)
- XMPP-аккаунт для бота (JID + пароль)

## Установка

### Способ 1: Скрипт-установщик (рекомендуется)

```bash
cd xmpp-hermes-adapter
chmod +x install.sh
./install.sh
```

Скрипт сам:
1. Установит slixmpp в venv Hermes
2. Скопирует плагин в `~/.hermes/plugins/platforms/xmpp/`
3. Включит плагин
4. Добавит заготовку конфигурации в config.yaml

### Способ 2: Вручную

#### Шаг 1. Установить slixmpp

```bash
# Найти venv Hermes (обычно ~/.hermes/hermes-agent/venv)
HERMES_VENV=~/.hermes/hermes-agent/venv

# Установить slixmpp
$HERMES_VENV/bin/pip install slixmpp
```

#### Шаг 2. Скопировать плагин

```bash
mkdir -p ~/.hermes/plugins/platforms/xmpp
cp adapter.py    ~/.hermes/plugins/platforms/xmpp/adapter.py
cp plugin.yaml   ~/.hermes/plugins/platforms/xmpp/plugin.yaml
cp __init__.py   ~/.hermes/plugins/platforms/xmpp/__init__.py
```

#### Шаг 3. Включить плагин

```bash
hermes plugins enable platforms/xmpp
```

#### Шаг 4. Настроить конфигурацию

Добавить в `~/.hermes/config.yaml`:

```yaml
gateway:
  platforms:
    xmpp:
      enabled: true
      extra:
        jid: "bot@your-domain.com"        # JID бота
        password: "your-password"         # пароль бота
        server: "your-domain.com"         # сервер (опционально, автоиз JID)
        port: 5222                        # порт (по умолчанию 5222)
        use_tls: true                     # использовать STARTTLS
        allowed_jids: []                  # [] = разрешить всем, или список JID
        allow_all_users: false            # true = разрешить всем (для dev)
        muc_nick: "hermes-bot"            # ник в MUC комнатах
        home_channel: ""                  # MUC для cron/уведомлений (опционально)
```

ИЛИ через переменные окружения в `~/.hermes/.env`:

```bash
XMPP_JID=bot@your-domain.com
XMPP_PASSWORD=your-password
XMPP_SERVER=your-domain.com              # опционально
XMPP_PORT=5222                           # опционально
XMPP_USE_TLS=true                        # опционально
XMPP_ALLOWED_JIDS=user1@domain.com,user2@domain.com
XMPP_ALLOW_ALL_USERS=false
XMPP_HOME_CHANNEL=room@conference.your-domain.com  # опционально
XMPP_MUC_NICK=hermes-bot                 # опционально
```

Важно: для авторизации пользователей нужно установить либо
`XMPP_ALLOWED_JIDS` (список разрешённых JID через запятую), либо
`XMPP_ALLOW_ALL_USERS=1` (разрешить всем). Без этого gateway будет
помечать входящие сообщения как "Unauthorized user".

#### Шаг 5. Перезапустить gateway

```bash
hermes gateway restart
```

## Проверка

После перезапуска проверьте логи:

```bash
hermes gateway status
tail -20 ~/.hermes/logs/gateway.log | grep -i xmpp
```

Должно появиться:

```
XMPP: connecting as bot@your-domain.com (server=your-domain.com, port=5222)
XMPP: connected and authenticated as bot@your-domain.com
✓ xmpp connected
```

### Отправка тестового сообщения

```bash
hermes send -t xmpp:user@domain.com "Привет! XMPP адаптер работает!"
```

### Проверка входящих сообщений

Напишите сообщение на JID бота с любого XMPP-клиента. В логах должно появиться:

```
inbound message: platform=xmpp user=... chat=... msg='...'
response ready: platform=xmpp chat=... time=...s
[XMPP] Sending response (...) to ...
```

## Структура плагина

```
xmpp/
├── __init__.py    # экспорт функции register
├── adapter.py     # полный код адаптера (XMPPAdapter + register)
└── plugin.yaml    # манифест плагина
```

## Настройка для Snikket

[Snikket](https://snikket.org/) — это XMPP-сервер на базе Prosody. Настройка
стандартная:

```yaml
gateway:
  platforms:
    xmpp:
      enabled: true
      extra:
        jid: "bot@your-snikket-domain.com"
        password: "bot-password"
        server: "your-snikket-domain.com"
        port: 5222
        use_tls: true
        allow_all_users: true             # или указать allowed_jids
        muc_nick: "hermes-bot"
```

## Решение проблем

### "slixmpp not installed"

```bash
~/.hermes/hermes-agent/venv/bin/pip install slixmpp
```

### "XMPP: authentication failed"

Проверьте JID и пароль. Убедитесь что аккаунт существует на сервере.

### "Unauthorized user" в логах

Gateway отклоняет сообщения потому что не настроена авторизация.
Установите `XMPP_ALLOW_ALL_USERS=1` в `~/.hermes/.env` или
`XMPP_ALLOWED_JIDS=user@domain.com`, затем `hermes gateway restart`.

### Плагин не появляется в `hermes plugins list`

```bash
hermes plugins enable platforms/xmpp
hermes gateway restart
```

### Бот не отображается "онлайн"

Убедитесь что gateway запущен:

```bash
hermes gateway status
hermes gateway start   # если не запущен
```

## Лицензия

MIT. Используйте свободно.