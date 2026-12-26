<div align="center">
  <p><a href="https://github.com/Nekit678/WaveLinkAdapter/blob/main/README.md">English</a> · <strong>Русский</strong></p>
  <img src="https://raw.githubusercontent.com/Nekit678/WaveLinkAdapter/main/examples/web_mixer/web/favicon.svg" width="96" height="96" alt="WaveLinkAdapter logo">
  <h1>WaveLinkAdapter</h1>
  <p><strong>Асинхронный Python-клиент для локального WebSocket / JSON-RPC API Elgato Wave Link 3.x</strong></p>
  <p>
    <a href="https://pypi.org/project/wavelink-adapter/"><img src="https://img.shields.io/pypi/v/wavelink-adapter?style=flat-square&amp;logo=pypi&amp;logoColor=white" alt="Версия на PyPI"></a>
    <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&amp;logo=python&amp;logoColor=white" alt="Python 3.11+"></a>
    <a href="https://www.elgato.com/us/en/s/wave-link-app"><img src="https://img.shields.io/badge/Wave%20Link-3.x-12A8E8?style=flat-square" alt="Wave Link 3.x"></a>
    <a href="https://github.com/Nekit678/WaveLinkAdapter/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Nekit678/WaveLinkAdapter/ci.yml?branch=main&amp;style=flat-square&amp;label=CI&amp;logo=githubactions&amp;logoColor=white" alt="Статус CI"></a>
    <a href="https://github.com/Nekit678/WaveLinkAdapter/blob/main/LICENSE"><img src="https://img.shields.io/pypi/l/wavelink-adapter?style=flat-square" alt="Лицензия MIT"></a>
  </p>
  <p>
    Управляйте каналами, миксами, устройствами, эффектами и подписками Wave Link<br>
    из Python, WSL или готовой web-консоли для планшета.
  </p>
  <p>
    <a href="#быстрый-старт">Быстрый старт</a> ·
    <a href="https://pypi.org/project/wavelink-adapter/">PyPI</a> ·
    <a href="#web-mixer">Web Mixer</a> ·
    <a href="#карта-api">API</a> ·
    <a href="#разработка">Разработка</a>
  </p>
</div>

---

## О проекте

`WaveLinkAdapter` подключается к запущенному Elgato Wave Link, автоматически
находит его локальный WebSocket-порт и предоставляет удобный асинхронный API с
типизированными моделями данных. Проект можно использовать как основу для:

- интеграции со Stream Deck;
- REST API или WebSocket-шлюза;
- настольного приложения;
- домашней автоматизации;
- собственного интерфейса управления звуком.

В репозитории также есть готовый **Web Mixer** — адаптивная сенсорная консоль,
которая работает в браузере без Node.js и отдельной сборки.

> [!NOTE]
> WaveLinkAdapter — неофициальный проект сообщества, не связанный с Elgato и не
> одобренный компанией. Elgato и Wave Link являются товарными знаками их
> владельцев.

> [!IMPORTANT]
> В версии 0.2.0 `WaveLinkClient` из версии 0.1.1 заменён на `WaveLinkAdapter`
> и `WaveLinkAPI`.
> [Инструкция по миграции](docs/MIGRATION.ru.md) описывает несовместимые
> изменения, включая ожидание готовности сессии и типизацию RPC.

## Содержание

- [Возможности](#возможности)
- [Как это работает](#как-это-работает)
- [Требования](#требования)
- [Установка](#установка)
- [Быстрый старт](#быстрый-старт)
- [Web Mixer](#web-mixer)
- [Основные сценарии](#основные-сценарии)
- [События и состояние](#события-и-состояние)
- [Настройка клиента](#настройка-клиента)
- [Карта API](#карта-api)
- [Обработка ошибок](#обработка-ошибок)
- [Тесты](#тесты)
- [Структура проекта](#структура-проекта)
- [Архитектура](docs/ARCHITECTURE.ru.md)
- [История изменений](CHANGELOG.md)

## Возможности

| | Возможность | Что даёт |
|:--:|---|---|
| 🔎 | Автопоиск порта | Чтение `ws-info.json` в Windows и WSL с резервным поиском по портам Wave Link 3.x. |
| ⚡ | Асинхронный JSON-RPC | Параллельные запросы, индивидуальные таймауты и корректное сопоставление ответов. |
| 🔁 | Переподключение | Экспоненциальная задержка и восстановление подписок и метаданных плагина. |
| 🎚️ | Управление микшером | Каналы, миксы, входы, выходы, mute, уровни, маршрутизация и эффекты. |
| 🎛️ | Wave Link 3.5 | Микшеры Wave Cast, Soundboard и режимы окна в ревизии интерфейса 3. |
| 📡 | События | Обычные и типизированные обработчики, а также асинхронные потоки событий. |
| 🧩 | Типизированные модели | `dataclass`-схемы, проверка входных данных и сохранение неизвестных полей API. |
| 📚 | Документация для IDE | Подробные docstring для каждого публичного класса, метода, результата и исключения. |
| 🛠️ | Низкоуровневый доступ | Универсальный `call()` для методов, у которых ещё нет готовой обёртки. |
| 📱 | Web-интерфейс | Готовый локальный микшер для компьютера или планшета. |

## Как это работает

```mermaid
flowchart LR
    WL["Elgato Wave Link<br>Windows"] <-->|"WebSocket · JSON-RPC"| Core["WaveLinkAdapter<br>asyncio"]
    Core --> Types["wavelink_adapter.api<br>dataclass-модели"]
    Core --> App["Ваше приложение"]
    Core --> Gateway["WebSocket-шлюз"]
    Gateway --> Browser["Web Mixer<br>браузер / планшет"]
```

Создайте один `WaveLinkAdapter` для управления подключением. До запуска и
после переподключений `adapter.api` возвращает один и тот же `WaveLinkAPI`.
Его можно передать нескольким задачам для чтения состояния, регистрации
обработчиков и параллельной отправки команд.

## Требования

- Python `3.11+`;
- Elgato Wave Link `3.x`, запущенный в Windows;
- `websockets>=16,<17`;
- Windows или WSL для автоматического поиска локального экземпляра Wave Link.

Python 3.11 требуется из-за использования `asyncio.timeout()`.

## Установка

Установите библиотеку из PyPI в виртуальное окружение с Python 3.11 или новее.

```bash
python -m pip install "wavelink-adapter==0.2.0"
```

Для запуска Web Mixer или разработки клонируйте репозиторий и установите
пакет из исходников в отдельное окружение.

```bash
git clone https://github.com/Nekit678/WaveLinkAdapter.git
cd WaveLinkAdapter
python -m venv .venv
```

<details>
<summary><strong>Windows PowerShell</strong></summary>

```powershell
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

</details>

<details>
<summary><strong>Linux / WSL</strong></summary>

```bash
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

</details>

Перед подключением запустите Wave Link. В WSL клиент найдёт `ws-info.json` на
смонтированных Windows-дисках автоматически.

## Быстрый старт

```python
import asyncio

from wavelink_adapter import WaveLinkAdapter


async def main() -> None:
    async with WaveLinkAdapter() as api:
        await api.wait_until_ready(timeout=10)
        info = await api.get_application_info()
        print(f"Wave Link {info.version}")

        for channel in await api.get_channels():
            print(channel.id, channel.name, channel.is_muted)


asyncio.run(main())
```

При входе в блок адаптер запускает фоновые задачи и возвращает `WaveLinkAPI`.
Перед первой командой дождитесь `wait_until_ready()`. При выходе из блока
адаптер остановится, даже если команда завершилась ошибкой.

### Долгоживущий клиент

При ручном запуске обработчики можно зарегистрировать через `adapter.api`
до подключения. Один адаптер обслуживает все запросы приложения.

```python
import asyncio

from wavelink_adapter import WaveLinkAdapter


async def serve(shutdown: asyncio.Event) -> None:
    adapter = WaveLinkAdapter(rpc_timeout=5.0)
    adapter.api.on_typed("channelChanged", print)
    try:
        api = await adapter.start()
        await api.wait_until_ready(timeout=10)
        print(await api.get_channels())
        await shutdown.wait()
    finally:
        await adapter.stop()
```

Для запуска после `stop()` создайте новый экземпляр адаптера.

## Web Mixer

Готовый пример находится в
[`examples/web_mixer`](https://github.com/Nekit678/WaveLinkAdapter/tree/main/examples/web_mixer).
Он запускает Python-шлюз, раздаёт встроенный web-интерфейс и использует одно
общее соединение с Wave Link для всех браузеров. Web Mixer доступен в клоне
репозитория и не устанавливается вместе с wheel основной библиотеки.

```bash
python -m examples.web_mixer.server
```

После запуска откройте **<http://127.0.0.1:8765>**.

Web Mixer поддерживает:

- уровни и mute каналов для каждого микса;
- управление входами, выходами и главным выходом;
- программные, VST- и аппаратные DSP-эффекты;
- gain, gain lock и баланс Mic/PC;
- маршрутизацию приложений между каналами;
- живые стереоиндикаторы уровней;
- автоматическое переподключение и восстановление meter-подписок.

### Доступ с планшета

В доверенной локальной сети запустите сервер на всех интерфейсах:

```bash
python -m examples.web_mixer.server --host 0.0.0.0
```

Затем откройте на планшете `http://IP-КОМПЬЮТЕРА:8765`. Локальные адреса из
диапазонов `10.0.0.0/8`, `172.16.0.0/12` и `192.168.0.0/16` разрешены по
умолчанию.

Дополнительные параметры сервера:

```bash
python -m examples.web_mixer.server \
  --host 127.0.0.1 \
  --port 9000 \
  --allow-origin http://localhost:5173
```

| Параметр | Назначение |
|---|---|
| `--host` | Интерфейс для прослушивания. |
| `--port` | HTTP- и WebSocket-порт, по умолчанию `8765`. |
| `--wavelink-host` | Хост с доступным Wave Link RPC. |
| `--allow-origin` | Разрешённый Origin; параметр можно повторять. |
| `--no-web-ui` | Запустить только WebSocket-шлюз. |
| `--debug` | Включить подробное журналирование. |

> [!WARNING]
> Значение `--allow-origin '*'` отключает проверку Origin. Не публикуйте шлюз в
> интернет без отдельной аутентификации и TLS-прокси.

## Основные сценарии

### Получение состояния

Следующие фрагменты выполняются внутри готовой сессии из примера выше.
Используйте идентификаторы, которые Wave Link вернул для вашей конфигурации.

```python
inputs = await api.get_input_devices()
outputs = await api.get_output_devices()
channels = await api.get_channels()
mixes = await api.get_mixes()

for channel in channels:
    print("channel", channel.id, channel.name)

for mix in mixes:
    print("mix", mix.id, mix.name)
```

### Управление каналами и миксами

```python
await api.set_channel_level(channel_id, 0.5)
await api.set_channel_mute(channel_id, True)
await api.set_channel_mix_level(channel_id, mix_id, 0.75)
await api.set_channel_mix_mute(channel_id, mix_id, False)
await api.set_channel_effect_enabled(channel_id, effect_id, True)

await api.set_mix_level(mix_id, 0.9)
await api.set_mix_mute(mix_id, False)
```

### Управление входами и выходами

```python
await api.set_input_mute(device_id, input_id, True)
await api.set_input_gain(device_id, input_id, 0.65)
await api.set_input_gain_lock(device_id, input_id, True)
await api.set_input_mic_pc_mix(device_id, input_id, 0.5)
await api.set_input_effect_enabled(device_id, input_id, effect_id, True)

await api.set_output_level(output_device_id, output_id, 0.8)
await api.set_output_mute(output_device_id, output_id, False)
await api.set_output_mix(output_device_id, output_id, mix_id)
await api.set_main_output(output_device_id, output_id)
```

Методы управления уровнями ограничивают числовые значения диапазоном
от `0.0` до `1.0` и отклоняют `NaN`, бесконечность и `bool`.

### Типизированные модели

Именованные методы возвращают модели `dataclass` из `wavelink_adapter`.
Поля доступны как атрибуты в формате `snake_case`.

```python
for channel in await api.get_channels():
    print(channel.id, channel.name, channel.is_muted)
    for mix in channel.mixes or []:
        print(mix.identifier, mix.level)
```

Каждая схема поддерживает преобразование в обе стороны:

```python
from wavelink_adapter import ChannelUpdate


update = ChannelUpdate(id="channel-id", level=0.5, is_muted=False)
print(update.to_dict())
# {'id': 'channel-id', 'level': 0.5, 'isMuted': False}
```

При разборе проверяются обязательные поля, типы и вложенные структуры.
Неизвестные поля новой версии Wave Link сохраняются в `extra`, поэтому они не
теряются при обратной сериализации.

### Вызов RPC по имени

Для известных методов `call()` проверяет те же контракты, что и именованные
операции. Передайте модель параметров или опустите `params` при чтении.
В результате вы получите модель или список моделей. Незарегистрированные
методы принимают и возвращают обычные значения JSON.

```python
from wavelink_adapter import ChannelUpdate

channels = await api.call("getChannels", timeout=2.0)
result = await api.call("setChannel", ChannelUpdate(channel_id, is_muted=True))
```

В шлюзе JSON-RPC преобразуйте входные параметры через
`decode_params(method, params)` из `wavelink_adapter.protocol` перед вызовом
`api.call()`. Передайте результат в `encode_result(method, result)`, чтобы
восстановить формат ответа, включая обёртку пустых коллекций. Для неизвестных
методов обе функции сохраняют исходную структуру JSON.

## События и состояние

Обычный обработчик получает исходные параметры уведомления:

```python
from wavelink_adapter import JsonValue


def log_focused_app(params: JsonValue) -> None:
    print("Focused application:", params)


api.on("focusedAppChanged", log_focused_app)
await api.subscribe_focused_app()
```

Для известных событий доступен типизированный вариант:

```python
from wavelink_adapter import FocusedAppChanged


def on_focused_app(event: FocusedAppChanged) -> None:
    print(event.name)


api.on_typed("focusedAppChanged", on_focused_app)
await api.subscribe_focused_app()
```

Или асинхронный поток level meter:

```python
await api.subscribe_level_meter("channel", channel_id)

async for meters in api.stream_level_meters(queue_size=64):
    for meter in meters.channels or []:
        print(meter.id, meter.level_left_percentage)
```

Также доступны `stream_events()`, `stream_focused_app_changes()` и
`stream_input_device_changes()`. Обработчики удаляются через `off()` и
`off_typed()`.

Закрытие потока снимает локальный обработчик. Чтобы отключить подписку
на сервере, передайте тот же идентификатор и `enabled=False`. Метод
`await api.subscribe_all_level_meters()` включает все локальные индикаторы.
На смену активного приложения и индикаторы Wave Cast подпишитесь отдельно.

`api.snapshot` возвращает независимую копию состояния текущей сессии без
сетевого запроса. Кэш заполняется при чтении и получении уведомлений.
Если нужен результат сразу после изменения, используйте ответ команды.

При переполнении очереди уведомлений транспорта адаптер записывает имя события
в журнал и отбрасывает поступившее уведомление, чтобы не задерживать ответы RPC.
Кэш может устареть. Перед следующим чтением `api.snapshot` заново запросите
нужную коллекцию, например через `await api.get_channels()`. Если переполнилась
очередь отдельного потока событий, новые события пропускает только этот
потребитель. Поток `stream_sessions()` удаляет самый старый статус из очереди,
чтобы сохранить последний.

### Переподключение

По умолчанию адаптер повторяет попытки подключения, в том числе при первом
запуске. При обрыве связи кэш очищается. Адаптер не отправляет повторно
команды, которые уже выполнялись. До готовности сессии вызов команды
завершается с `WaveLinkDisconnectedError`.
При `auto_reconnect=False` после неудачного перебора адресов сессия завершается.
Причина сохраняется в `api.session.reason` и в исключении из `wait_until_ready()`.

Поток `api.stream_sessions()` выдаёт текущий статус и последующие изменения.
Когда новая сессия готова, заново запросите нужные коллекции. Проверьте
в `status.failures`, удалось ли восстановить метаданные плагина и подписки.
Локальные обработчики сохраняются между подключениями.

## Настройка клиента

По умолчанию адаптер ищет порт в `ws-info.json` и проверяет порты 1884–1893.
Для фиксированного адреса задайте функцию, которая возвращает список URL.
Адаптер вызывает её при каждой попытке подключения.
Функция работает в отдельном потоке. Ограничьте время её работы, поскольку
остановка адаптера не прерывает уже запущенную синхронную функцию.
При `OSError` или `ValueError` адаптер сообщает причину в статусе `failed`.
Если включено автоматическое переподключение, поиск повторяется.

```python
from wavelink_adapter import WaveLinkAdapter

adapter = WaveLinkAdapter(addresses=lambda: ["ws://127.0.0.1:1884"])
```

| Параметр | По умолчанию | Назначение |
|---|:---:|---|
| `addresses` | `discover_addresses` | Функция возвращает адреса WebSocket по приоритету. Адаптер проверяет каждый адрес. |
| `rpc_timeout` | `10.0` | Таймаут RPC. Значение `None` отключает его. |
| `open_timeout`, `close_timeout` | по `3.0` | Таймаут открытия и закрытия соединения. При превышении времени закрытия адаптер принудительно разрывает соединение. |
| `probe_timeout`, `send_timeout` | по `10.0` | Таймаут проверки сервиса и отправки запроса. |
| `queue_size` | `256` | Размер каждой очереди транспорта. Размер очереди потока событий задаётся отдельно. |
| `auto_reconnect` | `True` | Повторять попытки при неудачном подключении и после потери связи. |
| `reconnect_initial_delay` | `0.5` | Начальная задержка между попытками. |
| `reconnect_max_delay` | `10.0` | Максимальная задержка при её удвоении. |

Все таймауты и задержки указаны в секундах. Для диагностики настройте
логгер `wavelink_adapter` через стандартный модуль `logging`.

## Карта API

| Категория | Методы |
|---|---|
| Адаптер | `start`, `stop`, `api` |
| Сессия | `wait_until_ready`, `is_ready`, `session`, `stream_sessions`, `snapshot` |
| Чтение | `get_application_info`, `get_input_devices`, `get_output_devices`, `get_channels`, `get_mixes`, `get_remote_mixers` |
| Soundboard | `get_sounds`, `get_sound_categories`, `trigger_sound`, `trigger_random_sound` |
| Окно | `get_window_mode`, `set_window_mode` |
| Входы | `set_input_device`, `set_input_mute`, `set_input_gain`, `set_input_gain_lock`, `set_input_mic_pc_mix`, `set_input_effect_enabled` |
| Выходы | `set_output_device`, `set_main_output`, `set_output_level`, `set_output_mute`, `set_output_mix`, `remove_output_from_mix` |
| Каналы | `set_channel`, `set_channel_level`, `set_channel_mute`, `set_channel_mix_level`, `set_channel_mix_mute`, `set_channel_effect_enabled`, `add_to_channel` |
| Миксы | `set_mix`, `set_mix_level`, `set_mix_mute` |
| События | `on`, `off`, `on_typed`, `off_typed`, `stream_events` и специализированные stream-методы |
| Подписки | `set_subscription`, `subscribe_focused_app`, `subscribe_level_meter`, `subscribe_all_level_meters` |
| Интеграции | `set_plugin_info`, `call` |

Для пакетного обновления входов передайте `InputDeviceUpdate(device_id, inputs)`
в `api.set_input_device()`. Модели запросов и исключения доступны из
`wavelink_adapter` и `wavelink_adapter.api`.

## Обработка ошибок

```python
from wavelink_adapter import (
    WaveLinkDisconnectedError,
    WaveLinkProtocolError,
    WaveLinkRpcError,
    WaveLinkSchemaError,
    WaveLinkSendError,
    WaveLinkTimeoutError,
)


try:
    await api.set_channel_level(channel_id, 0.5)
except WaveLinkTimeoutError as exc:
    print("Wave Link не ответил:", exc)
except WaveLinkDisconnectedError as exc:
    print("Соединение потеряно:", exc)
except WaveLinkRpcError as exc:
    print("RPC error:", exc.code, exc.message, exc.data)
except WaveLinkSchemaError as exc:
    print("Неверные параметры:", exc)
except WaveLinkSendError as exc:
    print("Ошибка отправки:", exc)
except WaveLinkProtocolError as exc:
    print("Неожиданная структура ответа:", exc)
```

| Исключение | Причина |
|---|---|
| `WaveLinkRpcError` | Wave Link вернул JSON-RPC `error`. |
| `WaveLinkProtocolError` | Ответ не соответствует ожидаемому контракту. |
| `WaveLinkDisconnectedError` | Сессия недоступна или сменилась во время запроса. |
| `WaveLinkTimeoutError` | Истёк таймаут RPC или ожидания готовности. |
| `WaveLinkSendError` | Не удалось закодировать или отправить запрос. |
| `WaveLinkSchemaError` | Нарушена схема модели или параметров RPC. |

## Тесты

```bash
python -m unittest discover -v
```

Для обычного прогона Wave Link не требуется. Тесты проверяют
19 методов и 16 типов уведомлений через локальный тестовый WebSocket-сервер.

### Интеграция с Wave Link 3.5

Запустите Wave Link 3.5 с ревизией API 3 и активным индикатором уровня.
Базовый набор проверяет чтение, кэш, подписки и ошибки для отсутствующих звуков.

```bash
python -m unittest -v tests.live
WAVELINK_SOAK_SECONDS=600 python -m unittest -v tests.live.LiveTests.test_soak
```

Для дополнительных проверок задайте переменные окружения перед запуском
базового набора. В PowerShell используйте, например, `$env:WAVELINK_RESTART = "1"`.

| Переменная | Действия на стенде |
|---|---|
| `WAVELINK_WRITES=1` | Тест повторно отправит текущие настройки канала, микса, входа, выхода и окна, затем назначит последнее приложение тому же программному каналу. Подготовьте эти объекты заранее. |
| `WAVELINK_TEST_SOUND=Silence` | Добавьте короткий звук с уникальным именем `Silence` в отдельную пустую категорию. Тест воспроизведёт его напрямую и случайным выбором внутри категории. |
| `WAVELINK_RESTART=1` | По сигналу теста полностью завершите Wave Link и откройте его снова в течение 120 с. Тест проверит сброс кэша, восстановление подписок, новые события и повторное чтение. |
| `WAVELINK_SOAK_SECONDS=600` | Тест подписывается на все локальные индикаторы и сверяет кэш с ответами на четыре параллельных запроса. Между группами запросов пауза 0,2 с. Оставьте настройки микшера неизменными. |
| `WAVELINK_EVENT_SECONDS=300` | За отведённое время вызовите все 16 событий. Тест сообщит о пропущенных типах и завершится ошибкой при неполном покрытии. |

Для проверки событий меняйте состав и настройки каналов, миксов, входов
и выходов. Подключите или отключите микшер Wave Cast, измените категории
и звуки Soundboard, запустите звук, смените режим окна и активное приложение.
Запросите экспорт профиля в Stream Deck для тестового клиента `SD`.
Используйте тестовую конфигурацию, в которой можно прерывать аудио.

На стенде Windows с Wave Link `3.5.0.5259` получены ответы всех 19 методов
и 14 типов уведомлений. Для `remoteMixersChanged` нужен второй компьютер
с настроенным Wave Cast. При открытии компактных окон `getWindowMode`
продолжал возвращать `fullSized`, а `windowModeChanged` не пришло.
Оба типа проверены на локальном тестовом сервере.

## Структура проекта

```text
WaveLinkAdapter/
├── pyproject.toml                # Метаданные сборки и пакета
├── LICENSE                       # Лицензия MIT
├── src/
│   └── wavelink_adapter/
│       ├── __init__.py           # Публичный API
│       ├── composition.py        # Жизненный цикл WaveLinkAdapter
│       ├── api/                  # WaveLinkAPI и публичные типы
│       ├── runtime/              # Сессии, кэш, события и подписки
│       ├── protocol/             # Типизированные модели и контракты RPC
│       ├── messaging.py          # Сопоставление запросов и ответов, таймауты
│       ├── rpc_errors.py         # Общие ошибки RPC
│       ├── transport/            # WebSocket и JSON-RPC
│       ├── wave_link.py          # Поиск и проверка сервиса
│       └── py.typed              # Маркер типизации PEP 561
├── tests/                        # Автотесты и отдельные проверки live.py
├── CHANGELOG.md                  # История изменений
├── docs/                         # Архитектура и инструкции по миграции
└── examples/
    └── web_mixer/
        ├── server.py             # HTTP / WebSocket-шлюз
        ├── test_server.py
        └── web/                  # HTML, CSS и JavaScript без сборщика
```

## Разработка

Перед отправкой изменений:

```bash
python -m unittest discover -v
python -m compileall src tests examples
python -m build
python -m twine check dist/*
```

Публикация релизов автоматизирована через GitHub Actions и PyPI Trusted
Publishing. Однократная настройка и порядок выпуска описаны в
[инструкции по релизам](https://github.com/Nekit678/WaveLinkAdapter/blob/main/RELEASING.md).

Issues и pull request'ы приветствуются. При изменении RPC-контракта добавьте
тест, который фиксирует новую форму запроса или ответа, и укажите версию Wave
Link, на которой она была проверена.

---

<div align="center">
  Сделано для локальных интеграций с Elgato Wave Link.
</div>
