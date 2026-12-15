# Bitget WebSocket client

Клиент подключается к публичному WebSocket API Bitget по TLS и получает поток `ticker` для `BTCUSDT`.

## Архитектура

Программа работает в одном потоке. Сетевое чтение, обработка TLS callback, запись расшифрованных данных в Ring Buffer и разбор WebSocket-фреймов выполняются последовательно.

Начальная настройка (**cold path**) включает TCP/TLS handshake, HTTP Upgrade, отправку Subscribe и проверку ACK. Рыночные сообщения, полученные до ACK, сохраняются и передаются в Ring Buffer после подтверждения подписки.

Основной цикл (**hot path**) выполняет:

1. Чтение данных из TCP-сокета.
2. Расшифровку TLS через Botan.
3. Запись данных в Ring Buffer.
4. Разбор полных WebSocket-фреймов.
5. Обработку котировок и Ping/Pong.

Ring Buffer хранит байты между TLS callback и WebSocket parser. Обычно parser обрабатывает данные прямо в памяти кольца. Если фрейм пересекает конец массива, он временно копируется в scratch-буфер.

## Сборка

Требуются Linux/WSL, C++23, CMake, Boost и Botan 3. В `CMakeLists.txt` указан путь к Botan: `/opt/botan-3`.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
```

## Запуск

```bash
./build/run
```

Клиент подключается к `ws.bitget.com:443`, использует endpoint `/v2/ws/public` и подписывается на `SPOT ticker BTCUSDT`. Для остановки нажмите `Ctrl+C`.
