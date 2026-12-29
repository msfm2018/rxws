import 'dart:async';
import 'dart:io';

import 'package:rxws/src/rx_ws.dart';

/// Verifies that explicitly replacing an active connection resets transient
/// state and that an in-flight send on the old socket cannot block the new one.
///
/// Run: dart run tool/connect_replacement_smoke_test.dart
Future<void> main() async {
  final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
  var requestCount = 0;
  final peers = <WebSocket>[];
  final serverSubscription = server.listen((request) async {
    final peer = await WebSocketTransformer.upgrade(request);
    peers.add(peer);
    peer.listen((message) {
      if (message is String) peer.add(message);
    });
  });

  final client = RxWs(autoReconnect: false);
  final firstOpen = Completer<void>();
  final secondOpen = Completer<void>();
  final echoed = Completer<String>();
  var openCount = 0;

  final openSubscription = client.onOpen.listen((_) {
    openCount++;
    if (openCount == 1 && !firstOpen.isCompleted) firstOpen.complete();
    if (openCount == 2 && !secondOpen.isCompleted) secondOpen.complete();
  });
  final messageSubscription = client.messages.listen((message) {
    if (message == 'replacement-connection-check' && !echoed.isCompleted) {
      echoed.complete(message as String);
    }
  });

  try {
    final url = 'ws://127.0.0.1:${server.port}/';

    await client.connect(url);
    await firstOpen.future.timeout(const Duration(seconds: 5));
    stdout.writeln('PASS: first connection opened.');

    // Start a large send and immediately replace its socket. If the old
    // asynchronous flush is still pending, its completion must not leave the
    // shared sending flag stuck or consume the replacement queue.
    client.sendBinary(List<int>.filled(8 * 1024 * 1024, 0x5A));
    await client.connect(url);
    await secondOpen.future.timeout(const Duration(seconds: 5));
    stdout.writeln('PASS: explicit connect replaced the active connection.');

    client.sendText('replacement-connection-check');
    final result = await echoed.future.timeout(const Duration(seconds: 5));
    if (result != 'replacement-connection-check') {
      throw StateError('Unexpected echo from replacement connection: $result');
    }
    stdout.writeln('PASS: replacement connection sends and receives after old send.');
    if (openCount != 2 || !client.isConnected) {
      throw StateError('Unexpected connection state: opens=$openCount, state=${client.state}.');
    }

    stdout.writeln('ALL CONNECT REPLACEMENT TESTS PASSED.');
  } finally {
    client.close();
    await openSubscription.cancel();
    await messageSubscription.cancel();
    await serverSubscription.cancel();
    for (final peer in peers) {
      try {
        await peer.close();
      } catch (_) {}
    }
    await server.close(force: true);
  }
}
