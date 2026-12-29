import 'dart:async';
import 'dart:io';

import 'package:rxws/src/rx_ws.dart';

/// Manual smoke test for the public WSS echo endpoint.
///
/// Run from the package root:
///   dart run tool/wss_echo_smoke_test.dart
///
/// This checks DNS/TLS, the WebSocket upgrade handshake, and a text
/// message round-trip. It is intentionally not part of `flutter test`
/// because it depends on an external public service and network access.
Future<void> main() async {
  const url = 'wss://echo.websocket.org';
  final probe =
      'rxws-wss-smoke-${DateTime.now().microsecondsSinceEpoch}';

  final client = RxWs(autoReconnect: false);
  final opened = Completer<void>();
  final echoed = Completer<String>();

  final openSubscription = client.onOpen.listen((_) {
    if (!opened.isCompleted) opened.complete();
  });
  final messageSubscription = client.messages.listen((message) {
    // The service may send an informational greeting after connecting.
    // Only accept the exact unique probe as the echo response.
    if (message == probe && !echoed.isCompleted) {
      echoed.complete(message as String);
    }
  });
  final errorSubscription = client.onError.listen((error) {
    if (!opened.isCompleted) opened.completeError(error);
    if (!echoed.isCompleted) echoed.completeError(error);
  });

  try {
    stdout.writeln('Connecting to $url ...');
    await client.connect(url).timeout(const Duration(seconds: 15));

    await opened.future.timeout(
      const Duration(seconds: 15),
      onTimeout: () => throw TimeoutException(
        'TCP connected, but the WebSocket handshake did not open in time.',
      ),
    );
    stdout.writeln('PASS: WSS connection and handshake established.');

    client.sendText(probe);
    final response = await echoed.future.timeout(
      const Duration(seconds: 10),
      onTimeout: () => throw TimeoutException(
        'The echo server did not return the test message.',
      ),
    );

    if (response != probe) {
      throw StateError('Echo mismatch: expected "$probe", got "$response".');
    }

    stdout.writeln('PASS: text message round-trip verified.');
    stdout.writeln('Received: $response');
  } finally {
    client.close();
    await openSubscription.cancel();
    await messageSubscription.cancel();
    await errorSubscription.cancel();
  }
}
