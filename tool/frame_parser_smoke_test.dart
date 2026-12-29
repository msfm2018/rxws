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
    0x01, 0x01, 0x61,
    0x82, 0x00,
  ]);
  await _expectProtocolError('one-byte close payload', [0x88, 0x01, 0x00]);
  await _expectProtocolError('reserved close status 1005', [0x88, 0x02, 0x03, 0xED]);
  await _expectProtocolError('reserved close status 1006', [0x88, 0x02, 0x03, 0xEE]);
  await _expectProtocolError('reserved close status 1015', [0x88, 0x02, 0x03, 0xF7]);
  await _expectProtocolError('reserved extension close status 2000', [0x88, 0x02, 0x07, 0xD0]);
  await _expectProtocolError('out-of-range close status 999', [0x88, 0x02, 0x03, 0xE7]);
  await _expectProtocolError('out-of-range close status 5000', [0x88, 0x02, 0x13, 0x88]);
  await _expectProtocolError('invalid UTF-8 close reason', [0x88, 0x03, 0x03, 0xE8, 0xFF]);
  await _expectProtocolError('invalid UTF-8 text payload', [0x81, 0x02, 0xC3, 0x28]);
  await _expectValidCloseStatusAndReason();
  stdout.writeln('ALL FRAME PARSER TESTS PASSED.');
}

Future<void> _expectValidCloseStatusAndReason() async {
  // 3000 is in the application/library-defined range; the reason is valid UTF-8.
  final peer = await _RawPeer.start([0x88, 0x05, 0x0B, 0xB8, 0x4F, 0x4B, 0x21]);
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
    await closed.future.timeout(const Duration(seconds: 5));
    if (error.isCompleted) {
      throw StateError('Valid close status/reason produced an error: ${await error.future}');
    }
    stdout.writeln('PASS: accepts a valid application close status and UTF-8 reason.');
  } finally {
    client.close();
    await openSub.cancel();
    await closeSub.cancel();
    await errorSub.cancel();
    await peer.close();
  }
}

Future<void> _runValidInterleavedFragmentCase() async {
  final peer = await _RawPeer.start([
    ..._frame(0x1, [104, 101, 108], fin: false),
    ..._frame(0x9, [112]),
    ..._frame(0x0, [108, 111]),
  ]);
  final client = RxWs(autoReconnect: true, maxRetry: 0);
  final opened = Completer<void>();
  final message = Completer<String>();
  final openSub = client.onOpen.listen((_) {
    if (!opened.isCompleted) opened.complete();
  });
  final messageSub = client.messages.listen((value) {
    if (value == 'hello' && !message.isCompleted) {
      message.complete(value as String);
    }
  });
  final errorSub = client.onError.listen((error) {
    stderr.writeln('UNEXPECTED ERROR: $error');
  });

  try {
    await client.connect(peer.url);
    await opened.future.timeout(const Duration(seconds: 5));
    await message.future.timeout(const Duration(seconds: 5));
    await peer.clientFrameSeen.future.timeout(const Duration(seconds: 5));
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
  _RawPeer._(this.server, this.frames, this.clientFrameSeen) {
    subscription = server.listen(_handleSocket);
  }

  final ServerSocket server;
  final List<int> frames;
  final Completer<void> clientFrameSeen;
  late final StreamSubscription<Socket> subscription;
  final sockets = <Socket>[];

  String get url => 'ws://127.0.0.1:${server.port}/';

  static Future<_RawPeer> start(List<int> frames) async {
    final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    return _RawPeer._(server, frames, Completer<void>());
  }

  void _handleSocket(Socket socket) {
    sockets.add(socket);
    final requestBytes = <int>[];
    var upgraded = false;
    socket.listen((data) {
      if (upgraded) {
        if (data.isNotEmpty && !clientFrameSeen.isCompleted) {
          clientFrameSeen.complete();
        }
        return;
      }

      requestBytes.addAll(data);
      final request = latin1.decode(requestBytes, allowInvalid: true);
      final end = request.indexOf('\r\n\r\n');
      if (end < 0) return;

      final keyMatch = RegExp(
        r'Sec-WebSocket-Key:\s*([^\r\n]+)',
        caseSensitive: false,
      ).firstMatch(request);
      if (keyMatch == null) {
        socket.destroy();
        return;
      }
      final accept = base64Encode(sha1
          .convert(utf8.encode(
              '${keyMatch.group(1)!.trim()}258EAFA5-E914-47DA-95CA-C5AB0DC85B11'))
          .bytes);
      socket.add(utf8.encode(
        'HTTP/1.1 101 Switching Protocols\r\n'
        'Upgrade: websocket\r\n'
        'Connection: Upgrade\r\n'
        'Sec-WebSocket-Accept: $accept\r\n\r\n',
      ));
      if (frames.isNotEmpty) socket.add(frames);
      upgraded = true;
    }, onError: (Object error) {
      stderr.writeln('Raw peer socket error: $error');
    });
  }

  Future<void> close() async {
    for (final socket in sockets) {
      socket.destroy();
    }
    await subscription.cancel();
    await server.close();
  }
}
