# Переход с WaveLinkClient 0.1.1 на WaveLinkAdapter

[English](MIGRATION.md) · [Руководство по API](../README.ru.md)

Имя пакета `wavelink-adapter` и импорт `wavelink_adapter` сохранены.
**Изменение несовместимо с кодом для 0.1.1.** Теперь `WaveLinkAdapter`
управляет подключением, а `WaveLinkAPI` выполняет команды. Перед первой
командой нужно явно дождаться готовности сессии.

## Что изменилось в публичном API

В корне пакета сохранились 48 из 50 имён версии 0.1.1. Удалены
`WaveLinkClient` и `ConnectionState`, добавлено 19 имён.

| Назначение | Новые экспорты из `wavelink_adapter` |
|---|---|
| Подключение и команды | `WaveLinkAdapter`, `WaveLinkAPI` |
| Сессия и состояние | `SessionStatus`, `RestorationResult`, `StateSnapshot` |
| RPC | `AddToChannelParams`, `SetPluginInfoParams`, `CommandResult`, `MethodResult`, `WaveLinkSendError` |
| Wave Cast и окно | `RemoteMixer`, `WindowMode`, `WindowModeSettings` |
| Soundboard | `Sound`, `SoundCategory`, `SoundImage`, `TriggerSoundParams`, `TriggerRandomSoundParams`, `TriggerRandomSoundResult` |

В `WaveLinkAPI` сохранились сигнатуры 32 из 46 публичных методов
`WaveLinkClient`. Изменились `set_input_device`, `call`, типизация `on_typed`
и `off_typed`, а также четыре метода `stream_*`. Для шести удалённых методов
замены приведены в разделах 1, 2 и 4.

Для проверки кода из этой ветки установите пакет из корня репозитория
в отдельное окружение с Python 3.11 или новее.

```bash
python -m pip install -e .
```

## 1. Замените импорты и запуск

Вместо `async with WaveLinkClient() as client` используйте следующий код.
При запущенном Wave Link он выведет список каналов.

```python
import asyncio

from wavelink_adapter import WaveLinkAdapter


async def main() -> None:
    async with WaveLinkAdapter() as api:
        await api.wait_until_ready(timeout=10)
        for channel in await api.get_channels():
            print(channel.id, channel.name)


asyncio.run(main())
```

Модели, типы обработчиков и исключения по-прежнему можно импортировать из
`wavelink_adapter`. Перенесите туда импорты из прежних модулей
`wavelink_adapter.client` и `wavelink_adapter.models`. Если вы уже работали
с прототипом `next_adapter`, замените этот префикс на `wavelink_adapter`.

| В 0.1.1 | В новом API |
|---|---|
| `client = WaveLinkClient()` | `adapter = WaveLinkAdapter()`. Передавайте `adapter.api` в компоненты, которым нужны только операции `WaveLinkAPI`. |
| `await client.connect()` | `api = await adapter.start()`, затем `await api.wait_until_ready(timeout=10)`. Вход в `async with` тоже только запускает фоновые задачи. |
| `await client.wait_until_connected(timeout=10)` | `status = await api.wait_until_ready(timeout=10)` возвращает `SessionStatus`. |
| `client.state is ConnectionState.CONNECTED` | `api.is_ready`. Для подробностей используйте `api.session.phase` и `api.session.reason`. |
| `client.connected_port`, `client.ws` | `api.session.address` содержит проверенный адрес WebSocket при восстановлении и в готовой сессии. Сам сокет скрыт. |
| `await client.close()` | `await adapter.stop()` в блоке `finally` при ручном запуске. Для повторного запуска после остановки создайте новый адаптер. |

Обработчики можно зарегистрировать через `adapter.api` до запуска.
Повторные вызовы `start()` во время работы и автоматические переподключения
сохраняют один экземпляр API.

## 2. Проверьте конфигурацию

Все параметры `WaveLinkAdapter` именованные. Время задаётся в секундах.
Если вы читали настройки из атрибутов клиента, храните их в приложении.

| В 0.1.1 | Что передать теперь |
|---|---|
| `host`, `discover_ports()`, `FALLBACK_PORTS` | По умолчанию адаптер ищет порт в `ws-info.json` в Windows и WSL, затем проверяет `127.0.0.1` на портах 1884–1893. Для фиксированного адреса задайте `addresses=lambda: ["ws://127.0.0.1:1884"]`. |
| `debug=True` | Настройте стандартный `logging` для логгера `wavelink_adapter`. Адаптер больше не записывает каждый кадр WebSocket в журнал. |
| `event_queue_size` | `queue_size=256` задаёт ёмкость очередей транспорта. У каждого потока событий свой `queue_size`, по умолчанию 256. Уберите явный `None` или укажите положительное целое число. |
| `open_timeout`, `close_timeout` | По умолчанию по 3 секунды. Требуются конечные положительные числа. Для проверки сервиса и отправки добавлены `probe_timeout` и `send_timeout`, по 10 секунд. |
| `rpc_timeout` | По умолчанию 10 секунд. `None` отключает общий таймаут RPC. Ожидание готовности ограничивается отдельно. |
| `reconnect_backoff` | Уберите параметр. Задержка удваивается от `reconnect_initial_delay=0.5` до `reconnect_max_delay=10.0`. |
| `auto_reconnect=True` | Теперь адаптер повторяет попытки и при недоступности Wave Link на старте. Для одного прохода по адресам задайте `False`. |

Чтобы сохранить поиск портов для другого хоста, импортируйте
`discover_addresses` из `wavelink_adapter.wave_link` и передайте
`addresses=lambda: discover_addresses(host)`. Адаптер вызывает эту функцию
заново при каждой попытке подключения.

## 3. Обновите команды и вызовы RPC

У методов чтения, управления каналами, миксами, отдельными входами и
выходами сохранились имена и параметры. Вызывайте их через `api`.
Проверьте отдельно пакетное обновление входов и прямые вызовы `call()`.

| В 0.1.1 | В новом API |
|---|---|
| `await client.set_input_device(device_id, inputs)` | `await api.set_input_device(InputDeviceUpdate(device_id, inputs))`, где `inputs` — список `InputUpdate`. |
| `(await client.call("getChannels"))["channels"]` | `await api.get_channels()` или `await api.call("getChannels")` возвращает `list[Channel]`. Используйте `channel.id` вместо `channel["id"]`. |
| `await client.call("setChannel", {"id": cid, "isMuted": True})` | `await api.set_channel_mute(cid, True)` или `await api.call("setChannel", ChannelUpdate(cid, is_muted=True))`. Результат имеет тип `ChannelUpdate`. |

Для известных методов `call()` применяет те же проверки, что и именованные
операции. Для чтения опустите `params` или передайте `None`. Для записи
передайте модель. Например, для `setPluginInfo` нужна `SetPluginInfoParams`,
для `addToChannel` — `AddToChannelParams`. Если на входе JSON, преобразуйте
его через `ChannelUpdate.from_dict(payload)`. Для передачи результата в JSON
используйте `to_dict()` у модели или у каждого элемента списка.
Незарегистрированные методы по-прежнему принимают и возвращают JSON.

- Передавайте строковые идентификаторы, флаги типа `bool` и конечные
  числовые уровни. `clamp01()` и методы управления уровнями ограничивают
  `int` и `float` диапазоном от 0 до 1. Строки и `bool` для уровней недопустимы.
- В `ChannelMix` и `ChannelMixUpdate` значения `id` и `mix_id` должны
  совпадать, если заданы оба. Для чтения используйте `identifier`.
- Приложение с ревизией интерфейса 3 получает `id` в `setChannel.mixes`
  и вложенные параметры в `setOutputDevice`. Адаптер сам преобразует
  прежние формы. В `OutputDeviceUpdate` укажите `outputs`, в обновлениях
  эффектов — `is_enabled`. Формат определяется при подключении.
- Если вы создаёте тестовые данные, укажите в `ApplicationInfo` значение
  `app_id="EWL"` и положительную целочисленную `interface_revision`
  (числом или строкой из цифр). Эти условия теперь проверяет сама модель.
- `Output.supports_mute`, `LevelValue.unit`, `LevelValue.step_size` и поля
  канала в `FocusedAppChannel` теперь читаются как атрибуты. В `extra`
  оставляйте только неизвестные поля. При сериализации дубликаты известных
  ключей вызывают `WaveLinkSchemaError`.

## 4. Перенесите подписки и кэш

| В 0.1.1 | В новом API |
|---|---|
| `await client.subscribe_realtime()` | `await api.subscribe_focused_app()` |
| `await client.try_subscribe_level_meters()` | Для прежнего поведения вызовите `await api.subscribe_focused_app()`, затем `await api.subscribe_all_level_meters()`. Второй метод охватывает только локальные индикаторы. |
| `client.on(method, handler)` | `api.on(method, handler)`. Аргумент обработчика имеет тип `JsonValue`. Перед доступом по ключу проверьте, что получили словарь. |
| `client.on_typed(...)`, `client.stream_events(...)` | Сохраните вызовы на `api`. Тип события зависит от имени. Например, `channelChanged` даёт `Channel`, а `channelsChanged` — `list[Channel]`. |
| `WaveLinkClient.TYPED_EVENT_METHODS`, `WaveLinkClient.LEVEL_METER_TYPES` | Имена событий доступны в ключах `wavelink_adapter.protocol.NOTIFICATION_REGISTRY`. Для типов индикаторов используйте `typing.get_args(LevelMeterType)`. |
| `client.channels`, `client.mixes` и другие свойства кэша | Читайте одноимённые поля `api.snapshot`, включая `application_info`, `input_devices`, `output_devices`, `main_output`, `focused_app` и `level_meters`. |

Для одного индикатора используйте `subscribe_level_meter()`. При отключении
передавайте тот же `sub_id`. В ревизии 3 подписки канала для разных миксов
независимы. Закрытие потока и удаление обработчика через `off()` или
`off_typed()` действуют только локально. При ошибке обхода всех индикаторов
уже подтверждённые подписки остаются активными.

В `on_typed()` и `stream_events()` имя известного события определяет тип
данных при статической проверке. Для переменной типа `str` используется
общий тип `WaveLinkEvent`. Методы `stream_events()`, `stream_level_meters()`,
`stream_input_device_changes()` и `stream_focused_app_changes()` возвращают
асинхронные генераторы. При досрочном выходе используйте `contextlib.aclosing`.

Каждое обращение к `api.snapshot` создаёт независимую копию состояния без
сетевого запроса. Кэш обновляют чтения и уведомления. Для немедленного
результата команды используйте её ответ. При разрыве связи кэш и очередь
событий прежней сессии очищаются.

## 5. Обработайте переподключение и ошибки

`api.stream_sessions()` сначала выдаёт текущий статус, затем переходы между
`disconnected`, `failed`, `restoring`, `ready` и `stopped`. При каждом новом
подключении адаптер пытается восстановить подтверждённые данные плагина и
подписки. Даже в состоянии `ready` отдельные шаги могут завершиться ошибкой.
Проверяйте `status.failures` и заново запрашивайте нужные коллекции.

```python
from wavelink_adapter import WaveLinkAPI, WaveLinkDisconnectedError


async def watch_sessions(api: WaveLinkAPI) -> None:
    async for status in api.stream_sessions():
        if not status.is_ready or status != api.session:
            continue
        for failure in status.failures:
            print(failure.operation, failure.target_id, failure.error)
        try:
            channels = await api.get_channels()
        except WaveLinkDisconnectedError:
            continue
        if status == api.session:
            print(status.connection_id, len(channels))
```

- Команда до готовности или во время переподключения сразу вызывает
  `WaveLinkDisconnectedError`. Для ожидания используйте `wait_until_ready()`.
  При истечении времени ожидания готовности или RPC возникает `WaveLinkTimeoutError`.
- Ошибка кодирования или отправки запроса вызывает новое исключение
  `WaveLinkSendError`. Ошибки схемы параметров вызывают `WaveLinkSchemaError`,
  нарушение контракта ответа — `WaveLinkProtocolError`.
- У `WaveLinkRpcError` доступны `code`, `message`, `data`, `method`, `request_id`
  и `is_invalid_params`. Конструктор больше не принимает строку или словарь.
  В тестах можно вернуть JSON-RPC `error` из тестового сервера.
- Адаптер больше не повторяет команды с другой формой параметров после
  ошибки `-32602`. При потере ответа или отмене после начала отправки
  команда уже могла выполниться. Перед повтором проверьте состояние.

## Проверка после переноса

Запустите `python -m unittest discover -v` из корня проекта. Для этой проверки
Wave Link не требуется. При запущенном Wave Link 3.5 можно отдельно проверить
чтение и кэш командой `python -m unittest -v tests.live.LiveTests.test_reads_and_cache`.

Новые операции Wave Cast (`get_remote_mixers`), Soundboard (`get_sounds`,
`get_sound_categories`, `trigger_sound`, `trigger_random_sound`) и управления
окном (`get_window_mode`, `set_window_mode`) перечислены в
[карте API](../README.ru.md#карта-api).
