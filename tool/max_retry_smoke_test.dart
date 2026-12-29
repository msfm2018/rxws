import 'dart:async';
import 'dart:io';

import 'package:rxws/src/rx_ws.dart';
import 'package:rxws/src/ws_client.dart' show WSState;

/// Verifies retry exhaustion and the final connection lifecycle.
///
/// Run: dart run tool/max_retry_smoke_test.dart
Future<void> main() async {
  final reserved = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
  final port = reserved.port;
  await reserved.close();

  const maxRetry = 2;
  final client = RxWs(autoReconnect: true, maxRetry: maxRetry);
  final thirdClose = Completer<void>();
  var errorCount = 0;
  var closeCount = 0;
  final observedStates = <WSState>[];

  final errorSub = client.onError.listen((_) => errorCount++);
  final closeSub = client.onClose.listen((_) {
    closeCount++;
    if (closeCount == maxRetry + 1 && !thirdClose.isCompleted) {
      thirdClose.complete();
    }
  });
  final stateSub = client.states.listen(observedStates.add);

  try {
    await client.connect('ws://127.0.0.1:$port/');

    // Initial attempt plus two retries, with 1s and 2s backoff.
    await thirdClose.future.timeout(const Duration(seconds: 8));

    // Wait longer than the next possible retry delay to prove the retry
    // budget is exhausted and no fourth connection attempt is started.
    await Future<void>.delayed(const Duration(seconds: 3));

    if (closeCount != maxRetry + 1) {
      throw StateError(
        'Expected ${maxRetry + 1} close events (initial + retries), got $closeCount.',
      );
    }
    if (errorCount != maxRetry + 1) {
      throw StateError(
        'Expected ${maxRetry + 1} connection errors, got $errorCount.',
      );
    }
    if (client.state != WSState.closed) {
      throw StateError('Expected final state closed, got ${client.state}.');
    }
    if (observedStates.isEmpty || observedStates.last != WSState.closed) {
      throw StateError('The final state event was not WSState.closed.');
    }

    stdout.writeln('PASS: maxRetry=$maxRetry allows exactly $maxRetry retries after the initial failure.');
    stdout.writeln('PASS: each failed attempt emits onError and one onClose.');
    stdout.writeln('PASS: retry exhaustion leaves the client in WSState.closed.');
    stdout.writeln('PASS: no additional retry starts after the retry budget is exhausted.');
    stdout.writeln('ALL MAX RETRY TESTS PASSED.');
  } finally {
    client.close();
    await errorSub.cancel();
    await closeSub.cancel();
    await stateSub.cancel();
  }
}
