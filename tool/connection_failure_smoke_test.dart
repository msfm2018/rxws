import 'dart:async';
import 'dart:io';

import 'package:rxws/src/rx_ws.dart';
import 'package:rxws/src/ws_client.dart' show WSState;

/// Verifies that a failed TCP connection emits both onError and onClose.
///
/// Run: dart run tool/connection_failure_smoke_test.dart
Future<void> main() async {
  final reserved = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
  final port = reserved.port;
  await reserved.close();

  final client = RxWs(autoReconnect: false, maxRetry: 0);
  final error = Completer<Object>();
  final closed = Completer<void>();
  var closeCount = 0;

  final errorSub = client.onError.listen((value) {
    if (!error.isCompleted) error.complete(value as Object);
  });
  final closeSub = client.onClose.listen((_) {
    closeCount++;
    if (!closed.isCompleted) closed.complete();
  });

  try {
    await client.connect('ws://127.0.0.1:$port/');
    final receivedError = await error.future.timeout(
      const Duration(seconds: 5),
    );
    await closed.future.timeout(const Duration(seconds: 5));

    if (receivedError is! SocketException &&
        receivedError is! TimeoutException) {
      throw StateError('Unexpected connection error type: $receivedError');
    }
    if (client.state != WSState.closed) {
      throw StateError('Client state is not closed: ${client.state}');
    }
    await Future<void>.delayed(const Duration(milliseconds: 100));
    if (closeCount != 1) {
      throw StateError('Expected exactly one onClose event, got $closeCount.');
    }

    stdout.writeln('PASS: TCP connection failure emits onError.');
    stdout.writeln('PASS: TCP connection failure emits onClose exactly once.');
    stdout.writeln('PASS: client ends in WSState.closed without auto-reconnect.');
    stdout.writeln('ALL CONNECTION FAILURE TESTS PASSED.');
  } finally {
    client.close();
    await errorSub.cancel();
    await closeSub.cancel();
  }
}
