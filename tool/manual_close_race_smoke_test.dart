import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:crypto/crypto.dart';
import 'package:rxws/src/rx_ws.dart';
import 'package:rxws/src/ws_client.dart' show WSState;

/// Verifies that manual close cancels a scheduled retry and safely aborts
/// an HTTP Upgrade handshake that has not completed.
///
/// Run: dart run tool/manual_close_race_smoke_test.dart
Future<void> main() async {
  await _expectManualCloseCancelsReconnect();
  await _expectManualCloseDuringHandshake();
  stdout.writeln('ALL MANUAL CLOSE RACE TESTS PASSED.');
}

Future<void> _expectManualCloseCancelsReconnect() async {
  final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
  final sockets = <Socket>[];
  var acceptedCount = 0;

  final serverSub = server.listen((socket) {
    sockets.add(socket);
    acceptedCount++;
    final request = <int>[];
    var upgraded = false;

    socket.listen((data) {
      if (upgraded) return;
      request.addAll(data);
      final text = latin1.decode(request, allowInvalid: true);
      if (!text.contains('\r\n\r\n')) return;

      final match = RegExp(
        r'Sec-WebSocket-Key:\s*([^\r\n]+)',
        caseSensitive: false,
      ).firstMatch(text);
      if (match == null) {
        socket.destroy();
        return;
      }

      final accept = base64Encode(sha1
          .convert(utf8.encode(
              '${match.group(1)!.trim()}258EAFA5-E914-47DA-95CA-C5AB0DC85B11'))
          .bytes);
      socket.add(utf8.encode(
        'HTTP/1.1 101 Switching Protocols\r\n'
        'Upgrade: websocket\r\n'
        'Connection: Upgrade\r\n'
        'Sec-WebSocket-Accept: $accept\r\n\r\n',
      ));
      upgraded = true;

      // Simulate a peer disconnect so the client schedules its 1s retry.
      Timer(const Duration(milliseconds: 100), socket.destroy);
    });
  });

  final client = RxWs(autoReconnect: true, maxRetry: 3);
  final closed = Completer<void>();
  var openCount = 0;
  var closeCount = 0;
  final openSub = client.onOpen.listen((_) => openCount++);
  final closeSub = client.onClose.listen((_) {
    closeCount++;
    if (!closed.isCompleted) closed.complete();
  });

  try {
    await client.connect('ws://127.0.0.1:${server.port}/');
    await closed.future.timeout(const Duration(seconds: 5));

    // _onClose has already scheduled the retry before this broadcast
    // listener runs. Manual close must cancel that pending Timer.
    client.close();
    await Future<void>.delayed(const Duration(milliseconds: 1500));

    if (acceptedCount != 1) {
      throw StateError('Expected no replacement connection, accepted $acceptedCount sockets.');
    }
    if (openCount != 1) {
      throw StateError('Expected exactly one onOpen event, got $openCount.');
    }
    if (closeCount != 1) {
      throw StateError('Expected exactly one onClose event, got $closeCount.');
    }
    if (client.state != WSState.closed) {
      throw StateError('Expected WSState.closed after manual close, got ${client.state}.');
    }

    stdout.writeln('PASS: manual close cancels a scheduled reconnect.');
  } finally {
    client.close();
    await openSub.cancel();
    await closeSub.cancel();
    await serverSub.cancel();
    for (final socket in sockets) {
      socket.destroy();
    }
    await server.close();
  }
}

Future<void> _expectManualCloseDuringHandshake() async {
  final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
  final accepted = Completer<void>();
  final sockets = <Socket>[];
  final serverSub = server.listen((socket) {
    sockets.add(socket);
    if (!accepted.isCompleted) accepted.complete();
    // Keep the TCP connection open but never complete the HTTP Upgrade.
  });

  final client = RxWs(autoReconnect: true, maxRetry: 3);
  final closed = Completer<void>();
  var openCount = 0;
  var closeCount = 0;
  final openSub = client.onOpen.listen((_) => openCount++);
  final closeSub = client.onClose.listen((_) {
    closeCount++;
    if (!closed.isCompleted) closed.complete();
  });

  try {
    await client.connect('ws://127.0.0.1:${server.port}/');
    await accepted.future.timeout(const Duration(seconds: 5));

    // The socket exists, but the HTTP Upgrade is still pending.
    client.close();
    await closed.future.timeout(const Duration(seconds: 3));
    await Future<void>.delayed(const Duration(milliseconds: 300));

    if (openCount != 0) {
      throw StateError('A connection opened after manual close during handshake.');
    }
    if (closeCount != 1) {
      throw StateError('Expected exactly one onClose event, got $closeCount.');
    }
    if (client.state != WSState.closed) {
      throw StateError('Expected WSState.closed, got ${client.state}.');
    }

    stdout.writeln('PASS: manual close aborts a pending HTTP Upgrade without reopening.');
  } finally {
    client.close();
    await openSub.cancel();
    await closeSub.cancel();
    await serverSub.cancel();
    for (final socket in sockets) {
      socket.destroy();
    }
    await server.close();
  }
}
