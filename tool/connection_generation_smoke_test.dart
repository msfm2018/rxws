import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:rxws/src/rx_ws.dart';

/// Verifies that a late handshake/close from an older connect() attempt
/// cannot replace or close a newer connection.
///
/// Run from the package root:
///   dart run tool/connection_generation_smoke_test.dart
Future<void> main() async {
  final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
  final firstRequest = Completer<void>();
  final releaseFirstHandshake = Completer<void>();
  final firstPeer = Completer<WebSocket>();
  final secondPeer = Completer<WebSocket>();
  var requestCount = 0;

  final serverSubscription = server.listen((request) async {
    final requestNumber = ++requestCount;
    if (requestNumber == 1) {
      if (!firstRequest.isCompleted) firstRequest.complete();
      await releaseFirstHandshake.future;
    }

    final peer = await WebSocketTransformer.upgrade(request);
    if (requestNumber == 1) {
      if (!firstPeer.isCompleted) firstPeer.complete(peer);
    } else if (requestNumber == 2) {
      if (!secondPeer.isCompleted) secondPeer.complete(peer);
    }

    peer.listen((message) => peer.add(message));
  });

  final client = RxWs(autoReconnect: false);
  var openCount = 0;
  final opened = Completer<void>();
  final echo = Completer<String>();
  final openSubscription = client.onOpen.listen((_) {
    openCount++;
    if (!opened.isCompleted) opened.complete();
  });
  final messageSubscription = client.messages.listen((message) {
    if (message == 'generation-check' && !echo.isCompleted) {
      echo.complete(message as String);
    }
  });
  final errorSubscription = client.onError.listen((error) {
    stderr.writeln('CLIENT ERROR: $error');
  });

  try {
    final url = 'ws://127.0.0.1:${server.port}/';
    stdout.writeln('Starting first connection attempt...');
    final firstConnect = client.connect(url);
    await firstRequest.future.timeout(const Duration(seconds: 5));

    stdout.writeln('Starting second connection attempt before first handshake completes...');
    await client.connect(url);
    await opened.future.timeout(const Duration(seconds: 5));
    stdout.writeln('PASS: newer connection opened.');

    // Let the old socket complete its handshake only after the new one is open.
    releaseFirstHandshake.complete();
    final oldPeer = await firstPeer.future.timeout(const Duration(seconds: 5));
    await Future<void>.delayed(const Duration(milliseconds: 300));
    oldPeer.close();

    await Future<void>.delayed(const Duration(milliseconds: 300));
    if (openCount != 1 || !client.isConnected) {
      throw StateError('A stale connection callback changed the active connection.');
    }
    stdout.writeln('PASS: late old-socket handshake/close did not affect new connection.');

    client.sendText('generation-check');
    final received = await echo.future.timeout(const Duration(seconds: 5));
    if (received != 'generation-check') {
      throw StateError('Unexpected echo: $received');
    }
    stdout.writeln('PASS: active connection still sends and receives.');

    await firstConnect;
    final peer = await secondPeer.future.timeout(const Duration(seconds: 5));
    await peer.close();
    stdout.writeln('ALL CONNECTION GENERATION TESTS PASSED.');
  } finally {
    if (!releaseFirstHandshake.isCompleted) {
      releaseFirstHandshake.complete();
    }
    client.close();
    await openSubscription.cancel();
    await messageSubscription.cancel();
    await errorSubscription.cancel();
    await serverSubscription.cancel();
    await server.close(force: true);
  }
}
