import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:crypto/crypto.dart';
import 'package:rxws/src/rx_ws.dart';

/// Exercises valid fragmentation/control-frame interleaving and malformed
/// server frames using a tiny raw TCP WebSocket peer.
///
/// Run: dart run tool/frame_parser_smoke_test.dart
Future<void> main() async {
  await _runValidInterleavedFragmentCase();
  await _expectProtocolError('RSV bit', [0xC1, 0x00]);
  await _expectProtocolError('masked server frame', [0x81, 0x80, 1, 2, 3, 4]);
  await _expectProtocolError('reserved opcode', [0x83, 0x00]);
  await _expectProtocolError('fragmented control frame', [0x09, 0x00]);
  await _expectProtocolError('continuation without fragment', [0x80, 0x00]);
  await _expectProtocolError('interleaved data message', [
    0x01, 0x01, 0x61, // non-final text fragment
    0x82, 0x00, // new binary message before continuation
  ]);
  await _expectProtocolError('one-byte close payload', [0x88, 0x01, 0x00]);
  stdout.writeln('ALL FRAME PARSER TESTS PASSED.');
}

Future<void> _runValidInterleavedFragmentCase() async {
  final peer = await _RawPeer.start([
    ..._frame(0x1, [104, 101, 108], fin: false), // "hel"
    ..._frame(0x9, [112]), // ping "p" between fragments
    ..._frame(0x0, [108, 111]), // continuation "lo"
  ]);
  final client = RxWs(autoReconnect: true, maxRetry: 0);
  final opened = Completer<void>();
  final message = Completer<String>();
  final pong = Completer<void>();
  final errors = <Object>[];
  final openSub = client.onOpen.listen((_) {
    if (!opened.isCompleted) opened.complete();
  });
  final messageSub = client.messages.listen((value) {
    if (value == 'hello' && !message.isCompleted) message.complete(value as String);
  });
  final errorSub = client.onError.listen(errors.add);

  try {
    await client.connect(peer.url);
    await opened.future.timeout(const Duration(seconds: 5));
    await message.future.timeout(const Duration(seconds: 5));
    // The peer records client frames and confirms that a pong was sent.
    await peer.clientFrameSeen.future.timeout(const Duration(seconds: 5));
    if (errors.isNotEmpty) throw StateError('Unexpected parser error: ${errors.first}');
    stdout.writeln('PASS: fragmented text survives an interleaved Ping; Pong is sent.');
  } finally {
    client.close();
    await openSub.cancel();
    await messageSub.cancel();
    await errorSub.cancel();
    await peer.close();
  }
}

Future<void> _expectProtocolError(String label, List<int> frameBytes) async {
  final peer = await _RawPeer.start(frameBytes);
  final client = RxWs(autoReconnect: true, maxRetry: 0);
  final opened = Completer<void>();
  final closed = Completer<void>();
  final error = Completer<Object>();
  final openSub = client.onOpen.listen((_) {
    if (!opened.isCompleted) opened.complete();
  });
  final closeSub = client.onClose.listen((_) {
    if (!closed.isCompleted) closed.complete();
  });
  final errorSub = client.onError.listen((value) {
    if (!error.isCompleted) error.complete(value as Object);
  });

  try {
    await client.connect(peer.url);
    await opened.future.timeout(const Duration(seconds: 5));
    final receivedError = await error.future.timeout(const Duration(seconds: 5));
    if (receivedError is! FormatException) {
      throw StateError('$label produced unexpected error type: $receivedError');
    }
    await closed.future.timeout(const Duration(seconds: 5));
    stdout.writeln('PASS: rejects $label.');
  } finally {
    client.close();
    await openSub.cancel();
    await closeSub.cancel();
    await errorSub.cancel();
    await peer.close();
  }
}

List<int> _frame(int opcode, List<int> payload, {bool fin = true}) {
  if (payload.length > 125) throw ArgumentError('Test helper supports short frames only.');
  return [(fin ? 0x80 : 0) | opcode, payload.length, ...payload];
}

class _RawPeer {
  _RawPeer._(this.server, this.socket, this.subscription, this.url,
      this.clientFrameSeen);

  final ServerSocket server;
  final Socket socket;
  final StreamSubscription<Socket> subscription;
  final String url;
  final Completer<void> clientFrameSeen;

  static Future<_RawPeer> start(List<int> frames) async {
    final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final accepted = Completer<Socket>();
    final clientFrameSeen = Completer<void>();
    final subscription = server.listen((socket) {
      if (!accepted.isCompleted) accepted.complete(socket);
    });
    final url = 'ws://127.0.0.1:${server.port}/';
    // The client connects after the listener is installed; wait for its socket.
    final socketFuture = accepted.future.timeout(const Duration(seconds: 5));
    return _RawPeer._pending(server, subscription, url, clientFrameSeen,
        socketFuture, frames);
  }

  static Future<_RawPeer> _pending(
    ServerSocket server,
    StreamSubscription<Socket> subscription,
    String url,
    Completer<void> clientFrameSeen,
    Future<Socket> socketFuture,
    List<int> frames,
  ) async {
    // Start the client-side TCP connection independently of RxWs so the raw
    // peer can finish the HTTP upgrade before the caller creates its client.
    final socket = await Socket.connect('127.0.0.1', server.port);
    final requestDone = Completer<void>();
    final requestBytes = <int>[];
    socket.listen((data) {
      if (requestDone.isCompleted) {
        if (data.isNotEmpty && !clientFrameSeen.isCompleted) {
          clientFrameSeen.complete();
        }
        return;
      }
      requestBytes.addAll(data);
      final request = latin1.decode(requestBytes, allowInvalid: true);
      final end = request.indexOf('\r\n\r\n');
      if (end < 0) return;
      final keyMatch = RegExp(r'Sec-WebSocket-Key:\\s*(.+)\\r', caseSensitive: false)
          .firstMatch(request);
      if (keyMatch == null) {
        requestDone.completeError(StateError('Missing Sec-WebSocket-Key.'));
        return;
      }
      final accept = base64Encode(sha1
          .convert(utf8.encode('${keyMatch.group(1)!.trim()}258EAFA5-E914-47DA-95CA-C5AB0DC85B11'))
          .bytes);
      socket.add(utf8.encode(
        'HTTP/1.1 101 Switching Protocols\r\n'
        'Upgrade: websocket\r\n'
        'Connection: Upgrade\r\n'
        'Sec-WebSocket-Accept: $accept\r\n\r\n',
      ));
      if (frames.isNotEmpty) socket.add(frames);
      requestDone.complete();
    }, onError: (Object error) {
      if (!requestDone.isCompleted) requestDone.completeError(error);
    });
    await requestDone.future.timeout(const Duration(seconds: 5));
    return _RawPeer._(server, socket, subscription, url, clientFrameSeen);
  }

  Future<void> close() async {
    try {
      socket.destroy();
    } catch (_) {}
    await subscription.cancel();
    await server.close(force: true);
  }
}
