# rxws

A reliable, cross-platform WebSocket client for **Dart and Flutter**.

```yaml
dependencies:
  rxws: ^2.0.0
```

Install with `dart pub get`.

## Features

- One package for Dart VM, Dart CLI/server, Flutter native, and web.
- No Flutter SDK dependency in the published package.
- Automatic reconnection with exponential backoff and configurable retry limits.
- Native WebSocket Ping/Pong heartbeat.
- Unified stream-based API for connection events, messages, errors, and state changes.
- Text, JSON, and binary messaging.
- Graceful close handshake with close-code and reason validation.
- RFC 6455 frame handling, including fragmentation and protocol validation.
- Native send queue/backpressure handling.

## Platform support

| Target | Implementation |
| --- | --- |
| Dart CLI / server | Native `dart:io` implementation |
| Flutter Android / iOS | Native `dart:io` implementation |
| Flutter Windows / macOS / Linux | Native `dart:io` implementation |
| Dart web / Flutter web | Browser WebSocket API via `package:web` |

The package selects the implementation at compile time. Application code uses the same `WsClient` API on every platform.

## Quick start

```dart
import 'package:rxws/rxws.dart';

Future<void> main() async {
  final client = createWsClient();

  client.onOpen.listen((_) {
    print('Connected');
    client.send('Hello WebSocket');
  });

  client.onMessage.listen((message) {
    print('Received: $message');
  });

  client.onError.listen((error) {
    print('WebSocket error: $error');
  });

  client.onClose.listen((_) {
    print('Disconnected');
  });

  client.onState.listen((state) {
    print('State: $state');
  });

  await client.connect('ws://127.0.0.1:8080/ws');
}
```

## API

### Connect

```dart
final client = createWsClient();
await client.connect('ws://localhost:8080/ws');
```

Both `ws://` and `wss://` URLs are supported.

### Custom headers

Custom handshake headers are supported by the native `dart:io` implementation:

```dart
await client.connect(
  'ws://localhost:8080/ws',
  headers: {'Authorization': 'Bearer your-token'},
);
```

**Browser limitation:** the browser WebSocket API does not allow applications to set arbitrary handshake headers. Use an authentication mechanism supported by your server and browser environment, such as secure cookies or an application-level authentication message.

### Send messages

```dart
client.send('Hello server');
client.sendJson({
  'type': 'subscribe',
  'channel': 'updates',
});
```

### Receive messages

```dart
client.onMessage.listen((message) {
  if (message is String) {
    print('Text: $message');
  } else {
    print('Binary message: $message');
  }
});
```

### Connection state

`onState` emits one of `WSState.connecting`, `WSState.open`, `WSState.closing`, or `WSState.closed`.

### Close the connection

```dart
client.close();
client.closeWithCode(1000, 'Normal closure');
```

For consistent behavior across native and browser platforms, `WsClient.closeWithCode` accepts `1000` or application/private codes from `3000` through `4999`. The UTF-8 encoded reason must not exceed 123 bytes. Invalid arguments throw `ArgumentError`. Codes such as `1006` describe abnormal closure and must not be sent in a Close frame.

## Reconnection and heartbeat

The native implementation includes automatic reconnection with exponential backoff and a configurable maximum retry count. It also sends WebSocket Ping frames and checks for the matching Pong response to detect dead connections.

Browsers do not expose control over WebSocket Ping/Pong frames to application code. The web implementation is therefore subject to browser WebSocket API behavior and restrictions.

For lower-level configuration, use `RxWs`:

```dart
import 'package:rxws/src/rx_ws.dart';

final socket = RxWs(
  autoReconnect: true,
  maxRetry: 5,
);

await socket.connect('ws://localhost:8080/ws');
```

## Migration from 1.x to 2.0

Version 2.0 removes the Flutter SDK dependency from the package itself, allowing pure Dart applications to use `rxws` without adding Flutter to their toolchain.

Update the dependency:

```yaml
dependencies:
  rxws: ^2.0.0
```

Review these behavior and platform notes when upgrading:

- `WsClient.closeWithCode` validates codes consistently across native and web targets: use `1000` or `3000–4999`.
- Arbitrary handshake headers are available on native targets, but restricted by browsers.
- Browser applications cannot directly send or observe WebSocket control Ping/Pong frames.
- Flutter applications can continue to depend on the package normally.

## Example application

The `example/` directory contains a separate Flutter application. It is not a dependency of the published package. Run its checks from that directory:

```bash
cd example
flutter pub get
flutter analyze
```

## Development checks

From the package root:

```bash
dart pub get
dart analyze
```

The `tool/` directory contains executable smoke tests for connection lifecycle, reconnection, frame parsing, heartbeat, close handshake, and related edge cases. Run an individual test with:

```bash
dart run tool/close_handshake_smoke_test.dart
```

## License

MIT. See [LICENSE](LICENSE).
