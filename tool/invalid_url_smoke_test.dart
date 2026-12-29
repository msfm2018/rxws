import 'dart:async';
import 'dart:io';

import 'package:rxws/src/rx_ws.dart';
import 'package:rxws/src/ws_client.dart' show WSState;

/// Verifies that invalid WebSocket URLs are rejected before network lifecycle
/// events or automatic reconnection can start.
///
/// Run: dart run tool/invalid_url_smoke_test.dart
Future<void> main() async {
  final client = RxWs(autoReconnect: true, maxRetry: 2);
  var errorEvents = 0;
  var closeEvents = 0;

  final errorSub = client.onError.listen((_) => errorEvents++);
  final closeSub = client.onClose.listen((_) => closeEvents++);

  try {
    var rejectedScheme = false;
    try {
      await client.connect('https://example.com/socket');
    } on ArgumentError {
      rejectedScheme = true;
    }
    if (!rejectedScheme) {
      throw StateError('A non-WebSocket URL was not rejected with ArgumentError.');
    }
    stdout.writeln('PASS: unsupported URL scheme throws ArgumentError.');

    var rejectedMissingHost = false;
    try {
      await client.connect('ws:///socket');
    } on ArgumentError {
      rejectedMissingHost = true;
    }
    if (!rejectedMissingHost) {
      throw StateError('A WebSocket URL without a host was not rejected.');
    }
    stdout.writeln('PASS: URL without a host throws ArgumentError.');

    var rejectedMalformedUri = false;
    try {
      await client.connect('ws://[invalid');
    } on FormatException {
      rejectedMalformedUri = true;
    }
    if (!rejectedMalformedUri) {
      throw StateError('A malformed URI was not rejected with FormatException.');
    }
    stdout.writeln('PASS: malformed URI throws FormatException.');

    // Longer than the first exponential-backoff interval: invalid input must
    // never enter the retry lifecycle.
    await Future<void>.delayed(const Duration(milliseconds: 1300));

    if (client.state != WSState.closed) {
      throw StateError('Invalid URL changed client state to ${client.state}.');
    }
    if (errorEvents != 0 || closeEvents != 0) {
      throw StateError(
        'Invalid URLs emitted lifecycle events: onError=$errorEvents, onClose=$closeEvents.',
      );
    }

    stdout.writeln('PASS: invalid URLs emit no onError/onClose and schedule no retry.');
    stdout.writeln('ALL INVALID URL TESTS PASSED.');
  } finally {
    await errorSub.cancel();
    await closeSub.cancel();
    client.close();
  }
}
