# Web Mixer Example

Шлюз использует один `WaveLinkAdapter` для всех браузеров. Он принимает
запросы JSON-RPC через WebSocket и раздаёт сенсорный интерфейс на том же порту.
Для запуска из корня репозитория установите локальную версию пакета.

```bash
python -m pip install -e .
python -m examples.web_mixer.server
```

Откройте `http://127.0.0.1:8765`.

Для доступа с планшета в доверенной локальной сети запустите шлюз на всех
интерфейсах.

```bash
python -m examples.web_mixer.server --host 0.0.0.0
```

После этого откройте `http://IP-КОМПЬЮТЕРА:8765`.

## Подключение и команды

Шлюз запускается, даже когда Wave Link закрыт. После подключения и
восстановления подписок `api.stream_sessions()` сообщает о готовности сессии.
Браузер получает `server.connectionChanged` и запрашивает актуальные данные
через `server.refreshState`. Метод `server.getState` читает `api.snapshot`
без обращения к Wave Link.

Шлюз преобразует параметры известных методов в модели для `api.call()` и
возвращает результаты в формате Wave Link. Например, `getChannels` отдаёт
браузеру объект с полем `channels`. При ошибке в параметрах браузер получает
код `-32602`.

## Структура

```text
examples/web_mixer/
├── server.py       # WebSocket/JSON-RPC шлюз и HTTP-раздача
├── test_server.py  # интеграционные тесты примера
└── web/
    ├── index.html
    ├── app.js
    ├── styles.css
    ├── manifest.webmanifest
    └── favicon.svg
```

Пример намеренно не требует Node.js и сборщика: клиент написан на нативных
HTML, CSS и JavaScript. Для отключения раздачи интерфейса используйте
`--no-web-ui`.
