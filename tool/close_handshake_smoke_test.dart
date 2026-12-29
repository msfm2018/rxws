import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:crypto/crypto.dart';
import 'package:rxws/src/rx_ws.dart';
import 'package:rxws/src/ws_client.dart' show WSState;

/// Verifies handshake timeout and both directions of the WebSocket close
/// handshake using local raw TCP peers.
///
/// Run: dart run tool/close_handshake_smoke_test.dart
Future<void> main() async {
  await _expectHandshakeTimeout();
  await _expectManualCloseFrame();
  await _expectManualCloseWithCodeAndReason();
  await _expectPeerCloseReply();
  stdout.writeln('ALL CLOSE/HANDSHAKE TESTS PASSED.');
}

Future<void> _expectHandshakeTimeout() async {
  final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
  final accepted = Completer<void>();
  final sockets = <Socket>[];
  final subscription = server.listen((socket) {
    sockets.add(socket);
    if (!accepted.isCompleted) accepted.complete();
    // Intentionally never send an HTTP Upgrade response.
  });

  final client = RxWs(autoReconnect: true, maxRetry: 0);
  final error = Completer<Object>();
  final closed = Completer<void>();
  final errorSub = client.onError.listen((value) {
    if (value is TimeoutException && !error.isCompleted) {
      error.complete(value);
    }
  });
  final closeSub = client.onClose.listen((_) {
    if (!closed.isCompleted) closed.complete();
  });

  try {
    await client.connect('ws://127.0.0.1:${server.port}/');
    await accepted.future.timeout(const Duration(seconds: 5));
    await error.future.timeout(const Duration(seconds: 13));
    await closed.future.timeout(const Duration(seconds: 5));
    if (client.state != WSState.closed) {
      throw StateError('Client did not enter closed state after handshake timeout.');
    }
    stdout.writeln('PASS: incomplete HTTP Upgrade handshake times out.');
  } finally {
    client.close();
    await errorSub.cancel();
    await closeSub.cancel();
    for (final socket in sockets) {
      socket.destroy();
    }
    await subscription.cancel();
    await server.close();
  }
}

Future<void> _expectManualCloseFrame() async {
  final peer = await _ClosePeer.start(
    sendCloseOnUpgrade: false,
    replyToClientClose: true,
  );
  final client = RxWs(autoReconnect: true, maxRetry: 0);
  final opened = Completer<void>();
  final closed = Completer<void>();
  final openSub = client.onOpen.listen((_) {
    if (!opened.isCompleted) opened.complete();
  });
  final closeSub = client.onClose.listen((_) {
    if (!closed.isCompleted) closed.complete();
  });

  try {
    await client.connect(peer.url);
    await opened.future.timeout(const Duration(seconds: 5));
    client.close();
    final payload = await peer.clientClosePayload.future.timeout(
      const Duration(seconds: 5),
    );
    await closed.future.timeout(const Duration(seconds: 5));
    if (payload.isNotEmpty) {
      throw StateError('Expected an empty manual Close payload, got $payload.');
    }
    if (client.state != WSState.closed) {
      throw StateError('Client did not finish manual close handshake.');
    }
    stdout.writeln('PASS: manual close waits for the peer Close response.');
  } finally {
    client.close();
    await openSub.cancel();
    await closeSub.cancel();
    await peer.close();
  }
}

Future<void> _expectManualCloseWithCodeAndReason() async {
  final peer = await _ClosePeer.start(
    sendCloseOnUpgrade: false,
    replyToClientClose: true,
  );
  final client = RxWs(autoReconnect: false, maxRetry: 0);
  final opened = Completer<void>();
  final closed = Completer<void>();
  final openSub = client.onOpen.listen((_) {
    if (!opened.isCompleted) opened.complete();
  });
  final closeSub = client.onClose.listen((_) {
    if (!closed.isCompleted) closed.complete();
  });

  try {
    await client.connect(peer.url);
    await opened.future.timeout(const Duration(seconds: 5));

    var rejectedInvalidCode = false;
    try {
      client.closeWithCode(1006, 'must not be sent');
    } on ArgumentError {
      rejectedInvalidCode = true;
    }
    if (!rejectedInvalidCode || !client.isConnected) {
      throw StateError('Invalid close code was not rejected before closing.');
    }

    var rejectedLongReason = false;
    try {
      client.closeWithCode(4001, '界' * 42);
    } on ArgumentError {
      rejectedLongReason = true;
    }
    if (!rejectedLongReason || !client.isConnected) {
      throw StateError('Close reason over 123 UTF-8 bytes was not rejected.');
    }

    const reason = '正常结束';
    client.closeWithCode(4001, reason);
    final payload = await peer.clientClosePayload.future.timeout(
      const Duration(seconds: 5),
    );
    await closed.future.timeout(const Duration(seconds: 5));

    if (payload.length < 2 ||
        ((payload[0] << 8) | payload[1]) != 4001 ||
        utf8.decode(payload.sublist(2)) != reason) {
      throw StateError('Unexpected Close payload: $payload.');
    }
    if (client.state != WSState.closed) {
      throw StateError('Client did not finish close-with-code handshake.');
    }
    stdout.writeln(
      'PASS: closeWithCode sends status and UTF-8 reason, and validates inputs.',
    );
  } finally {
    client.close();
    await openSub.cancel();
    await closeSub.cancel();
    await peer.close();
  }
}

Future<void> _expectPeerCloseReply() async {
  final peer = await _ClosePeer.start(sendCloseOnUpgrade: true);
  final client = RxWs(autoReconnect: false, maxRetry: 0);
  final opened = Completer<void>();
  final closed = Completer<void>();
  final openSub = client.onOpen.listen((_) {
    if (!opened.isCompleted) opened.complete();
  });
  final closeSub = client.onClose.listen((_) {
    if (!closed.isCompleted) closed.complete();
  });

  try {
    await client.connect(peer.url);
    await opened.future.timeout(const Duration(seconds: 5));
    final payload = await peer.clientClosePayload.future.timeout(
      const Duration(seconds: 5),
    );
    await closed.future.timeout(const Duration(seconds: 5));
    if (payload.length != 2 || payload[0] != 0x03 || payload[1] != 0xE8) {
      throw StateError('Client did not echo the peer Close payload: $payload.');
    }
    if (client.state != WSState.closed) {
      throw StateError('Client did not cleanly close after peer Close.');
    }
    stdout.writeln('PASS: peer Close is echoed and closes cleanly without auto-reconnect.');
  } finally {
    client.close();
    await openSub.cancel();
    await closeSub.cancel();
    await peer.close();
  }
}

class _ClosePeer {
  _ClosePeer._(this.server, this.sendCloseOnUpgrade, this.replyToClientClose) {
    subscription = server.listen(_accept);
  }

  final ServerSocket server;
  final bool sendCloseOnUpgrade;
  final bool replyToClientClose;
  final clientClosePayload = Completer<List<int>>();
  final sockets = <Socket>[];
  final _clientData = <int>[];
  late final StreamSubscription<Socket> subscription;

  String get url => 'ws://127.0.0.1:' + server.port.toString() + '/';

  static Future<_ClosePeer> start({
    required bool sendCloseOnUpgrade,
    bool replyToClientClose = false,
  }) async {
    final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    return _ClosePeer._(server, sendCloseOnUpgrade, replyToClientClose);
  }

  void _accept(Socket socket) {
    sockets.add(socket);
    final request = <int>[];
    var upgraded = false;
    socket.listen((data) {
      if (!upgraded) {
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
        if (sendCloseOnUpgrade) {
          socket.add([0x88, 0x02, 0x03, 0xE8]);
        }
        return;
      }
      _readClientClose(data);
    }, onError: (Object error) {
      stderr.writeln('Close peer socket error: $error');
    });
  }

  void _readClientClose(List<int> data) {
    _clientData.addAll(data);
    if (_clientData.length < 6) return;
    final opcode = _clientData[0] & 0x0F;
    final masked = (_clientData[1] & 0x80) != 0;
    if (opcode != 0x8 || !masked) return;

    final length = _clientData[1] & 0x7F;
    if (length > 125 || _clientData.length < 6 + length) return;
    final mask = _clientData.sublist(2, 6);
    final payload = List<int>.generate(
      length,
      (i) => _clientData[6 + i] ^ mask[i % 4],
    );
    if (!clientClosePayload.isCompleted) {
      clientClosePayload.complete(payload);
      if (replyToClientClose && sockets.isNotEmpty) {
        sockets.first.add([0x88, payload.length, ...payload]);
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
