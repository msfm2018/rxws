import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:crypto/crypto.dart';
import 'package:rxws/src/rx_ws.dart';

/// Verifies Ping/Pong handling, missed-Pong detection, and recovery.
///
/// Run: dart run tool/heartbeat_smoke_test.dart
Future<void> main() async {
  final peer = await _HeartbeatPeer.start();
  final client = RxWs(autoReconnect: true, maxRetry: 3);
  final opened = Completer<void>();
  final closed = Completer<void>();
  final secondClosed = Completer<void>();
  final thirdOpened = Completer<void>();
  var openCount = 0;
  var closeCount = 0;

  final openSub = client.onOpen.listen((_) {
    openCount++;
    if (openCount == 2 && !opened.isCompleted) opened.complete();
    if (openCount == 3 && !thirdOpened.isCompleted) thirdOpened.complete();
  });
  final closeSub = client.onClose.listen((_) {
    closeCount++;
    if (closeCount == 1 && !closed.isCompleted) closed.complete();
    if (closeCount == 2 && !secondClosed.isCompleted) secondClosed.complete();
  });
  final errorSub = client.onError.listen((error) {
    stderr.writeln('CLIENT ERROR: $error');
  });

  try {
    await client.connect(peer.url);
    // Wait for the first successful connection.
    await _waitFor(() => openCount == 1, const Duration(seconds: 5));

    // The peer deliberately withholds Pong for this Ping. It also sends its
    // own Ping, which the client must answer with the same payload.
    client.ping();
    await peer.firstClientPing.future.timeout(const Duration(seconds: 5));
    await peer.serverPingPong.future.timeout(const Duration(seconds: 5));
    stdout.writeln('PASS: client replies to server Ping with matching Pong payload.');

    // No Pong for 12 seconds must be treated as a disconnect, then reconnect.
    await closed.future.timeout(const Duration(seconds: 20));
    await opened.future.timeout(const Duration(seconds: 10));
    stdout.writeln('PASS: missing Pong triggers onClose and automatic reconnection.');

    // A Pong with the wrong payload must not satisfy the outstanding Ping.
    client.ping();
    await peer.secondClientPingWrongPongSent.future.timeout(
      const Duration(seconds: 5),
    );
    await secondClosed.future.timeout(const Duration(seconds: 20));
    await thirdOpened.future.timeout(const Duration(seconds: 10));
    stdout.writeln('PASS: a mismatched Pong does not cancel the heartbeat timeout.');

    // The next connection answers with the exact Ping payload.
    client.ping();
    await peer.thirdClientPingAnswered.future.timeout(
      const Duration(seconds: 5),
    );
    await Future<void>.delayed(const Duration(seconds: 2));
    if (closeCount != 2 || !client.isConnected) {
      throw StateError(
        'A matching Pong did not preserve the replacement connection '
        '(closeCount=$closeCount, state=${client.state}).',
      );
    }
    stdout.writeln('PASS: a matching Pong cancels timeout on the replacement connection.');
  } finally {
    client.close();
    await openSub.cancel();
    await closeSub.cancel();
    await errorSub.cancel();
    await peer.close();
  }

  stdout.writeln('ALL HEARTBEAT TESTS PASSED.');
}

Future<void> _waitFor(bool Function() condition, Duration timeout) async {
  final deadline = DateTime.now().add(timeout);
  while (!condition()) {
    if (DateTime.now().isAfter(deadline)) {
      throw TimeoutException('Condition was not met within $timeout.');
    }
    await Future<void>.delayed(const Duration(milliseconds: 20));
  }
}

List<int> _serverFrame(int opcode, List<int> payload) {
  if (payload.length > 125) {
    throw ArgumentError('Heartbeat test only uses short control frames.');
  }
  return [0x80 | opcode, payload.length, ...payload];
}

class _HeartbeatPeer {
  _HeartbeatPeer._(this.server) {
    subscription = server.listen(_accept);
  }

  final ServerSocket server;
  late final StreamSubscription<Socket> subscription;
  final sockets = <Socket>[];
  final firstClientPing = Completer<void>();
  final serverPingPong = Completer<void>();
  final secondClientPingWrongPongSent = Completer<void>();
  final thirdClientPingAnswered = Completer<void>();
  var _accepted = 0;

  String get url => 'ws://127.0.0.1:${server.port}/';

  static Future<_HeartbeatPeer> start() async {
    final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    return _HeartbeatPeer._(server);
  }

  void _accept(Socket socket) {
    sockets.add(socket);
    final connectionNumber = ++_accepted;

    final request = <int>[];
    final frameBuffer = <int>[];
    var upgraded = false;

    socket.listen((data) {
      if (!upgraded) {
        request.addAll(data);
        final requestText = latin1.decode(request, allowInvalid: true);
        final headerEnd = requestText.indexOf('\r\n\r\n');
        if (headerEnd < 0) return;

        final keyMatch = RegExp(
          r'Sec-WebSocket-Key:\s*([^\r\n]+)',
          caseSensitive: false,
        ).firstMatch(requestText);
        if (keyMatch == null) {
          socket.destroy();
          return;
        }

        final accept = base64Encode(
          sha1
              .convert(utf8.encode(
                '${keyMatch.group(1)!.trim()}258EAFA5-E914-47DA-95CA-C5AB0DC85B11',
              ))
              .bytes,
        );
        socket.add(utf8.encode(
          'HTTP/1.1 101 Switching Protocols\r\n'
          'Upgrade: websocket\r\n'
          'Connection: Upgrade\r\n'
          'Sec-WebSocket-Accept: $accept\r\n\r\n',
        ));
        upgraded = true;
        return;
      }

      frameBuffer.addAll(data);
      _readClientFrames(socket, connectionNumber, frameBuffer);
    }, onError: (Object error) {
      stderr.writeln('Heartbeat peer socket error: $error');
    });
  }

  void _readClientFrames(
    Socket socket,
    int connectionNumber,
    List<int> buffer,
  ) {
    while (buffer.length >= 2) {
      final opcode = buffer[0] & 0x0F;
      final masked = (buffer[1] & 0x80) != 0;
      final lengthCode = buffer[1] & 0x7F;
      var offset = 2;
      var length = lengthCode;

      if (lengthCode == 126) {
        if (buffer.length < offset + 2) return;
        length = (buffer[offset] << 8) | buffer[offset + 1];
        offset += 2;
      } else if (lengthCode == 127) {
        if (buffer.length < offset + 8) return;
        length = 0;
        for (var i = 0; i < 8; i++) {
          length = (length << 8) | buffer[offset++];
        }
      }

      if (!masked) {
        throw StateError('Client frame was not masked.');
      }
      if (buffer.length < offset + 4 + length) return;

      final mask = buffer.sublist(offset, offset + 4);
      offset += 4;
      final payload = List<int>.generate(
        length,
        (i) => buffer[offset + i] ^ mask[i % 4],
      );
      buffer.removeRange(0, offset + length);

      if (opcode == 0x9) {
        if (connectionNumber == 1) {
          if (!firstClientPing.isCompleted) firstClientPing.complete();
          // Send a server Ping to verify the client's matching Pong response.
          socket.add(_serverFrame(0x9, [0x51, 0x52]));
        } else if (connectionNumber == 2) {
          final wrongPayload = List<int>.from(payload);
          wrongPayload[0] ^= 0xFF;
          socket.add(_serverFrame(0xA, wrongPayload));
          if (!secondClientPingWrongPongSent.isCompleted) {
            secondClientPingWrongPongSent.complete();
          }
        } else {
          socket.add(_serverFrame(0xA, payload));
          if (!thirdClientPingAnswered.isCompleted) {
            thirdClientPingAnswered.complete();
          }
        }
      } else if (opcode == 0xA) {
        if (connectionNumber == 1 &&
            payload.length == 2 &&
            payload[0] == 0x51 &&
            payload[1] == 0x52 &&
            !serverPingPong.isCompleted) {
          serverPingPong.complete();
        }
      } else if (opcode == 0x8) {
        socket.add(_serverFrame(0x8, payload));
        socket.flush();
        socket.destroy();
        return;
      }
    }
  }

  Future<void> close() async {
    for (final socket in sockets) {
      socket.destroy();
    }
    await subscription.cancel();
    await server.close();
  }
}
