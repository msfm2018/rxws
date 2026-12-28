import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:rxws/src/rx_ws.dart';

/// Interactive reconnect smoke test using the public WSS echo endpoint.
///
/// Run from the package root:
///   dart run tool/wss_reconnect_smoke_test.dart
///
/// The user briefly disables the computer's network after the first echo.
/// Keep the outage short and restore the network as soon as the script reports
/// the disconnect. The test then verifies automatic reconnection, a second
/// echo round-trip, and that manual close stops further reconnects.
Future<void> main() async {
  const url = 'wss://echo.websocket.org';
  final client = RxWs(autoReconnect: true, maxRetry: 10);

  var openCount = 0;
  var expectedEcho = '';
  final firstOpen = Completer<void>();
  final firstDisconnect = Completer<void>();
  final secondOpen = Completer<void>();
  final echoReceived = Completer<String>();

  final openSubscription = client.onOpen.listen((_) {
    openCount++;
    stdout.writeln('EVENT: onOpen (#$openCount)');
    if (!firstOpen.isCompleted) firstOpen.complete();
    if (openCount >= 2 && !secondOpen.isCompleted) {
      secondOpen.complete();
    }
  });

  final closeSubscription = client.onClose.listen((_) {
    stdout.writeln('EVENT: onClose');
    if (!firstDisconnect.isCompleted) firstDisconnect.complete();
  });

  final stateSubscription = client.states.listen((state) {
    stdout.writeln('STATE: $state');
  });

  final messageSubscription = client.messages.listen((message) {
    stdout.writeln('MESSAGE: $message');
    if (message == expectedEcho && !echoReceived.isCompleted) {
      echoReceived.complete(message as String);
    }
  });

  final errorSubscription = client.onError.listen((error) {
    stderr.writeln('ERROR: $error');
  });

  Future<void> sendAndVerify(String label) async {
    expectedEcho = 'rxws-reconnect-$label-'
        '${DateTime.now().microsecondsSinceEpoch}';
    // A new completer is required for each round-trip; the first one is
    // replaced only after its previous future has completed.
    final response = Completer<String>();
    late final StreamSubscription<dynamic> temporarySubscription;
    temporarySubscription = client.messages.listen((message) {
      if (message == expectedEcho && !response.isCompleted) {
        response.complete(message as String);
      }
    });
    try {
      client.sendText(expectedEcho);
      final received = await response.future.timeout(
        const Duration(seconds: 12),
        onTimeout: () => throw TimeoutException(
          'No echo response received after $label.',
        ),
      );
      if (received != expectedEcho) {
        throw StateError('Echo mismatch after $label.');
      }
      stdout.writeln('PASS: $label echo round-trip.');
    } finally {
      await temporarySubscription.cancel();
    }
  }

  try {
    stdout.writeln('Connecting to $url ...');
    await client.connect(url).timeout(const Duration(seconds: 15));
    await firstOpen.future.timeout(const Duration(seconds: 20));
    stdout.writeln('PASS: initial WSS connection.');

    await sendAndVerify('initial');

    stdout.writeln('');
    stdout.writeln('ACTION: Disable this computer\'s Wi-Fi/network now.');
    stdout.writeln('The script will wait for rxws to report onClose.');
    await firstDisconnect.future.timeout(
      const Duration(seconds: 90),
      onTimeout: () => throw TimeoutException(
        'No disconnect event within 90 seconds. Restore the network and '
        'check whether the endpoint/network suppresses disconnect detection.',
      ),
    );

    stdout.writeln('');
    stdout.writeln('ACTION: Restore the computer\'s Wi-Fi/network now.');
    stdout.writeln('Waiting up to 180 seconds for automatic reconnection...');
    await secondOpen.future.timeout(
      const Duration(seconds: 180),
      onTimeout: () => throw TimeoutException(
        'rxws did not establish a second connection within 180 seconds. '
        'Check network access and the reconnect retry limit.',
      ),
    );
    stdout.writeln('PASS: automatic reconnection observed.');

    await sendAndVerify('after-reconnect');

    final opensBeforeManualClose = openCount;
    stdout.writeln('Closing client manually...');
    client.close();
    await Future<void>.delayed(const Duration(seconds: 5));

    if (openCount != opensBeforeManualClose) {
      throw StateError(
        'A new onOpen occurred after manual close; reconnect was not stopped.',
      );
    }

    stdout.writeln('PASS: manual close did not trigger another connection.');
    stdout.writeln('ALL RECONNECT SMOKE TESTS PASSED.');
  } finally {
    client.close();
    await openSubscription.cancel();
    await closeSubscription.cancel();
    await stateSubscription.cancel();
    await messageSubscription.cancel();
    await errorSubscription.cancel();
  }
}
