import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';
import 'package:crypto/crypto.dart';
import 'ws_client.dart';

/// WebSocket frame operation codes as defined in RFC 6455.
///
/// Each opcode represents a different type of WebSocket frame that can be
/// transmitted during the connection lifecycle.
enum OpCode {
  /// Indicates a continuation frame (used for fragmented messages)
  continuation,

  /// Text frame containing UTF-8 encoded text data
  text,

  /// Binary frame containing arbitrary binary data
  binary,

  /// Connection close frame
  close,

  /// Ping frame (for keepalive)
  ping,

  /// Pong frame (response to ping)
  pong,
}

/// A robust, production-ready WebSocket client for Dart applications.
///
/// [RxWs] implements a complete RFC 6455 WebSocket client with support for:
/// - **Auto-reconnection**: Automatic reconnection with exponential backoff
/// - **Heartbeat & Ping/Pong**: Built-in keepalive mechanism to detect dead connections
/// - **Message Fragmentation**: Automatic handling of fragmented messages
/// - **Backpressure Handling**: Queue-based message sending with flow control
/// - **TLS/SSL Support**: Secure WebSocket connections (wss://)
/// - **Custom Headers**: Support for adding custom HTTP headers during handshake
///
/// ## Key Features
///
/// - **State Management**: Track connection state through `WSState` enum
/// - **Stream-based API**: All events (open, close, message, error, state) are exposed as streams
/// - **Automatic Reconnection**: Configurable retry attempts with exponential backoff
/// - **Resource Cleanup**: Proper cleanup of sockets, timers, and stream controllers
///
/// ## Connection States
///
/// - `WSState.closed`: Initial state, connection closed
/// - `WSState.connecting`: Connection attempt in progress (handshake)
/// - `WSState.open`: Connection established, ready for communication
/// - `WSState.closing`: Graceful close in progress
///
/// ## Usage Example
///
/// ```dart
/// final rxWs = RxWs(autoReconnect: true, maxRetry: 10);
///
/// // Listen for connection established
/// rxWs.onOpen.listen((_) {
///   print('Connected!');
///   rxWs.sendText('Hello Server');
/// });
///
/// // Listen for incoming text messages
/// rxWs.messages.listen((message) {
///   if (message is String) {
///     print('Text: $message');
///   } else {
///     print('Binary: ${message.length} bytes');
///   }
/// });
///
/// // Listen for state changes
/// rxWs.states.listen((state) {
///   print('State: $state');
/// });
///
/// // Connect
/// await rxWs.connect('wss://echo.websocket.org');
///
/// // Send text
/// rxWs.sendText('Hello');
///
/// // Send binary
/// rxWs.sendBinary([1, 2, 3, 4, 5]);
///
/// // Ping to detect dead connections
/// rxWs.ping();
///
/// // Close gracefully
/// rxWs.close();
/// ```
class RxWs {
  /// The underlying socket connection
  Socket? _socket;

  /// Monotonically increasing token used to isolate callbacks from old sockets.
  int _connectionGeneration = 0;

  /// Current connection state
  WSState _state = WSState.closed;

  /// Returns the current connection state
  WSState get state => _state;

  /// Returns true if the connection is established and ready for communication
  bool get isConnected => _state == WSState.open;

  /// Returns true if a connection attempt is in progress
  bool get isConnecting => _state == WSState.connecting;

  /// Returns true if the connection is closed
  bool get isClosed => _state == WSState.closed;

  // Configuration parameters

  /// Whether to automatically attempt reconnection when connection is lost
  final bool autoReconnect;

  /// Maximum number of reconnection attempts before giving up
  final int maxRetry;

  // Stream controllers for connection events

  /// Internal stream controller for connection open events
  final _onOpenController = StreamController<void>.broadcast();

  /// Internal stream controller for connection close events
  final _onCloseController = StreamController<void>.broadcast();

  /// Internal stream controller for error events
  final _onErrorController = StreamController<dynamic>.broadcast();

  /// Returns a stream that emits when the connection is successfully opened
  Stream<void> get onOpen => _onOpenController.stream;

  /// Returns a stream that emits when the connection is closed
  Stream<void> get onClose => _onCloseController.stream;

  /// Returns a stream that emits error events
  Stream<dynamic> get onError => _onErrorController.stream;

  // Message stream

  /// Internal stream controller for incoming messages
  final _messageController = StreamController<dynamic>.broadcast();

  /// Returns a stream that emits incoming messages (either String or Uint8List for binary)
  Stream<dynamic> get messages => _messageController.stream;

  // State stream

  /// Internal stream controller for state change events
  final _stateController = StreamController<WSState>.broadcast();

  /// Returns a stream that emits connection state changes
  Stream<WSState> get states => _stateController.stream;

  // Internal buffers and state

  /// Receive buffer for accumulating frame data
  Uint8List _buffer = Uint8List(0);

  /// Buffer for accumulating fragmented message data
  final List<int> _fragmentBuffer = [];

  /// Stores the opcode of the first fragment in a fragmented message
  int? _fragmentOpcode;

  /// Handshake security key used for WebSocket upgrade validation
  String? _handshakeKey;

  // Backpressure queue management

  /// Queue of frames waiting to be sent
  final _sendQueue = <List<int>>[];

  /// Flag to prevent concurrent sends
  bool _isSending = false;

  // Reconnection management

  /// Current reconnection attempt count
  int _retry = 0;

  /// Cancelable timer for automatic reconnection.
  Timer? _reconnectTimer;

  /// 是否为用户主动关闭（防止主动 close 后仍然自动重连）
  bool _isManualClose = false;

  /// Prevents duplicate close notifications for the same connection.
  bool _closeEventEmitted = false;

  // Heartbeat and keepalive

  /// Timer for periodic heartbeat pings
  Timer? _heartbeat;

  /// Timer limiting the HTTP Upgrade handshake after TCP connects.
  Timer? _handshakeTimeout;

  /// Completes when the peer answers a locally initiated Close frame.
  Completer<void>? _closeHandshakeCompleter;

  /// Timer for pong response timeout
  Timer? _pongTimeout;

  /// Payload of the currently outstanding client Ping, if any.
  List<int>? _pendingPongPayload;

  // Connection information

  /// Remote host address
  late String _host;

  /// Remote port number
  late int _port;

  /// WebSocket path and query string (e.g., "/chat?room=123")
  late String _path;

  /// Whether to use TLS/SSL (wss:// vs ws://)
  bool _useTLS = false;

  /// Custom HTTP headers to include in the WebSocket upgrade request
  Map<String, String> headers = {};

  /// Creates a new [RxWs] instance with optional reconnection configuration.
  ///
  /// Parameters:
  ///   - [autoReconnect]: Enable automatic reconnection (default: true)
  ///   - [maxRetry]: Maximum reconnection attempts (default: 10)
  ///
  /// Example:
  /// ```dart
  /// final client = RxWs(autoReconnect: true, maxRetry: 5);
  /// ```
  RxWs({
    this.autoReconnect = true,
    this.maxRetry = 10,
  });

  // ---------------------------------------------------------------------------
  // Connection Management
  // ---------------------------------------------------------------------------

  /// Establishes a WebSocket connection to the specified [urlString].
  ///
  /// The URL must be a valid WebSocket URL starting with `ws://` or `wss://`.
  /// Optional [headers] can be provided for custom HTTP headers during the
  /// WebSocket upgrade handshake.
  ///
  /// The connection state will transition: closed → connecting → open (or closed on failure).
  ///
  /// If [autoReconnect] is enabled and the connection fails, automatic reconnection
  /// will be attempted with exponential backoff delay.
  ///
  /// Throws an [ArgumentError] if the URL scheme is not `ws://` or `wss://`.
  /// Throws an exception if the connection cannot be established within 10 seconds.
  ///
  /// Parameters:
  ///   - [urlString]: The WebSocket URL (e.g., 'wss://echo.websocket.org/')
  ///   - [headers]: Optional custom HTTP headers for the upgrade request
  ///
  /// Example:
  /// ```dart
  /// await rxWs.connect('wss://echo.websocket.org/');
  /// await rxWs.connect(
  ///   'wss://api.example.com/ws',
  ///   headers: {'Authorization': 'Bearer token123'}
  /// );
  /// ```
  Future<void> connect(String urlString, {Map<String, String>? headers}) async {
    // Validate caller input before replacing a live connection or entering the
    // retry lifecycle. Invalid URLs are programming/configuration errors, not
    // transient network failures, and must be reported to the caller.
    final uri = Uri.parse(urlString);
    if (uri.scheme != 'ws' && uri.scheme != 'wss') {
      throw ArgumentError(
          "Protocol error: URL must start with ws:// or wss://");
    }
    if (uri.host.isEmpty) {
      throw ArgumentError('WebSocket URL must include a host.');
    }

    final generation = ++_connectionGeneration;

    // A new explicit connection supersedes the entire previous connection
    // lifecycle, not only its socket. In particular, an old async flush must
    // not leave _isSending set and block the replacement connection's queue.
    final closeCompleter = _closeHandshakeCompleter;
    if (closeCompleter != null && !closeCompleter.isCompleted) {
      closeCompleter.complete();
    }
    _closeHandshakeCompleter = null;

    _reconnectTimer?.cancel();
    _reconnectTimer = null;
    _cleanup();

    Socket? connectingSocket;
    try {
      _isManualClose = false; // 重置主动关闭标志
      _closeEventEmitted = false;

      // Determine if using TLS (wss) or plain (ws)
      _useTLS = (uri.scheme == 'wss');
      _host = uri.host;

      // Default ports: 80 for ws, 443 for wss
      _port = uri.hasPort ? uri.port : (_useTLS ? 443 : 80);

      // Ensure path is not empty, default to "/"
      _path = uri.path.isEmpty ? "/" : uri.path;

      // Append query parameters if present
      if (uri.hasQuery) {
        _path += "?${uri.query}";
      }

      if (headers != null) this.headers = headers;

      _setState(WSState.connecting);

      // Connect via Socket or SecureSocket based on TLS requirement
      connectingSocket = await (_useTLS
              ? SecureSocket.connect(_host, _port)
              : Socket.connect(_host, _port))
          .timeout(const Duration(seconds: 10));

      // A newer connect()/close() may have superseded this pending attempt.
      if (generation != _connectionGeneration || _isManualClose) {
        connectingSocket.destroy();
        return;
      }
      _socket = connectingSocket;

      // Generate a cryptographically secure 16-byte handshake key.
      final key = base64Encode(
          List<int>.generate(16, (_) => Random.secure().nextInt(256)));
      _handshakeKey = key;

      // Format custom headers if provided
      final headerStr = this.headers.isNotEmpty
          ? "${this.headers.entries.map((e) => "${e.key}: ${e.value}").join("\r\n")}\r\n"
          : "";

      // Construct the standard HTTP WebSocket upgrade request
      final request = 'GET $_path HTTP/1.1\r\n'
          'Host: $_host:$_port\r\n'
          'Upgrade: websocket\r\n'
          'Connection: Upgrade\r\n'
          'Sec-WebSocket-Key: $key\r\n'
          'Sec-WebSocket-Version: 13\r\n'
          '$headerStr'
          '\r\n';

      connectingSocket.add(utf8.encode(request));
      _handshakeTimeout?.cancel();
      _handshakeTimeout = Timer(const Duration(seconds: 10), () {
        if (generation != _connectionGeneration ||
            _state != WSState.connecting ||
            _isManualClose) {
          return;
        }
        if (!_onErrorController.isClosed) {
          _onErrorController.add(
            TimeoutException('WebSocket handshake timed out after 10 seconds.'),
          );
        }
        _onClose(generation);
      });

      // Every callback is bound to the socket generation that created it.
      connectingSocket.listen(
        (data) => _onData(data, generation),
        onDone: () => _onClose(generation),
        onError: (_) => _onClose(generation),
      );
    } catch (error) {
      if (generation != _connectionGeneration || _isManualClose) return;
      if (!_onErrorController.isClosed) _onErrorController.add(error);
      // Route TCP/connect failures through the same one-shot close lifecycle
      // as socket and heartbeat failures before scheduling any retry.
      _onClose(generation);
    }
  }

  // ---------------------------------------------------------------------------
  // Data Frame Processing
  // ---------------------------------------------------------------------------

  /// Updates the internal connection state and notifies listeners via the state stream.
  void _setState(WSState s) {
    _state = s;
    if (!_stateController.isClosed) {
      _stateController.add(s);
    }
  }

  /// Handles incoming data from the socket.
  ///
  /// During handshake phase, validates the WebSocket upgrade response.
  /// After connection is established, parses incoming WebSocket frames.
  void _onData(Uint8List data, int generation) {
    if (generation != _connectionGeneration || _isManualClose) return;
    _buffer = Uint8List.fromList([..._buffer, ...data]);

    if (_state == WSState.connecting) {
      _tryCompleteHandshake(generation);
      return;
    }

    _parseFrames(generation);
  }

  /// Reports a failed HTTP Upgrade and enters the normal disconnect lifecycle.
  void _failHandshake(int generation, String reason) {
    if (generation != _connectionGeneration || _isManualClose) return;
    if (!_onErrorController.isClosed) {
      _onErrorController.add(FormatException('WebSocket handshake failed: $reason'));
    }
    _onClose(generation);
  }

  /// Completes the WebSocket handshake by validating the server's response.
  ///
  /// Validates:
  /// 1. HTTP 101 Switching Protocols response status
  /// 2. Sec-WebSocket-Accept header matches expected value (SHA1 + base64 of key)
  ///
  /// If validation succeeds, transitions to WSState.open and starts heartbeat.
  /// If validation fails, triggers reconnection attempt.
  void _tryCompleteHandshake(int generation) {
    if (generation != _connectionGeneration || _isManualClose) return;
    final str = utf8.decode(_buffer, allowMalformed: true);
    final headerEndIndex = str.indexOf("\r\n\r\n");

    if (headerEndIndex == -1) return; // Headers not fully received yet

    final headerPart = str.substring(0, headerEndIndex + 4);

    // Validate HTTP 101 response
    if (!headerPart.contains("101 Switching Protocols")) {
      _failHandshake(generation, 'server did not return HTTP 101');
      return;
    }

    // Validate and verify Sec-WebSocket-Accept header
    final acceptPattern = RegExp(r'Sec-WebSocket-Accept:\s*([a-zA-Z0-9+/=]+)',
        caseSensitive: false);
    final match = acceptPattern.firstMatch(headerPart);
    if (match == null) {
      _failHandshake(generation, 'missing Sec-WebSocket-Accept header');
      return;
    }

    final serverAccept = match.group(1)!;
    final expectedAccept = base64Encode(sha1
        .convert(utf8
            .encode("${_handshakeKey!}258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
        .bytes);

    if (serverAccept != expectedAccept) {
      _failHandshake(generation, 'invalid Sec-WebSocket-Accept header');
      return;
    }

    // Handshake successful - trim handshake data from buffer
    final headerBytesLength = utf8.encode(headerPart).length;
    if (_buffer.length > headerBytesLength) {
      _buffer = _buffer.sublist(headerBytesLength);
    } else {
      _buffer = Uint8List(0);
    }

    _handshakeTimeout?.cancel();
    _handshakeTimeout = null;

    // Reset retry count only after the WebSocket handshake succeeds.
    _retry = 0;

    // Update state and notify listeners
    _setState(WSState.open);
    _onOpenController.add(null);
    _startHeartbeat(generation);

    // Parse any frames that may have been received during handshake
    if (_buffer.isNotEmpty) {
      _parseFrames(generation);
    }
  }

  /// Current offset position in the receive buffer
  int _bufferOffset = 0;

  /// Discards bytes already consumed by the frame parser.
  ///
  /// Keeping only the unconsumed suffix prevents the receive buffer from
  /// retaining the entire history of a long-lived connection.
  void _compactReceiveBuffer() {
    if (_bufferOffset == 0) return;

    if (_bufferOffset >= _buffer.length) {
      _buffer = Uint8List(0);
    } else {
      _buffer = Uint8List.sublistView(_buffer, _bufferOffset);
    }
    _bufferOffset = 0;
  }

  /// Parses incoming WebSocket frames from the receive buffer.
  ///
  /// WebSocket frame format (RFC 6455):
  /// ```
  /// 0                   1                   2                   3
  /// 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
  /// +-+-+-+-+-------+-+-------------+-------------------------------+
  /// |F|R|R|R| opcode|M| Payload len |    Extended payload length    |
  /// |I|S|S|S|(4)   |A|     (7)     |             (0/16/64)         |
  /// |N|V|V|V|       |S|             |   (if payload len==126/127)   |
  /// | |1|2|3|       |K|             |                               |
  /// +-+-+-+-+-------+-+-------------+ - - - - - - - - - - - - - - - +
  /// |     Extended payload length continued, if payload len == 127  |
  /// + - - - - - - - - - - - - - - - +-------------------------------+
  /// |                                |Masking-key, if MASK set to 1  |
  /// +-------------------------------+-------------------------------+
  /// | Masking-key (continued)       |          Payload Data         |
  /// +-------------------------------+                               |
  /// |                     Payload Data continued ...                |
  /// +---------------------------------------------------------------+
  /// ```
  /// Maximum accepted incoming frame/message payload (16 MiB).
  /// This protects the client from unbounded allocations from a peer.
  static const int _maxIncomingPayloadLength = 16 * 1024 * 1024;

  /// Rejects a malformed peer frame and routes the failure through the
  /// ordinary disconnect/reconnect lifecycle.
  void _failFrameProtocol(int generation, String reason) {
    if (generation != _connectionGeneration || _isManualClose) return;
    final error = FormatException('Invalid WebSocket frame: $reason');
    if (!_onErrorController.isClosed) _onErrorController.add(error);
    _onClose(generation);
  }

  /// Parses server-to-client frames according to RFC 6455.
  ///
  /// Server frames must not be masked. Control frames are handled immediately,
  /// including when they arrive between fragments of a data message.
  void _parseFrames(int generation) {
    while (generation == _connectionGeneration &&
        _state == WSState.open &&
        !_isManualClose) {
      if (_bufferOffset + 2 > _buffer.length) {
        _compactReceiveBuffer();
        return;
      }

      var offset = _bufferOffset;
      final byte1 = _buffer[offset++];
      final fin = (byte1 & 0x80) != 0;
      final reserved = byte1 & 0x70;
      final opcode = byte1 & 0x0F;

      if (reserved != 0) {
        _failFrameProtocol(generation, 'RSV bits are set without an extension');
        return;
      }
      if (opcode != 0x0 &&
          opcode != 0x1 &&
          opcode != 0x2 &&
          opcode != 0x8 &&
          opcode != 0x9 &&
          opcode != 0xA) {
        _failFrameProtocol(generation, 'reserved or unknown opcode 0x${opcode.toRadixString(16)}');
        return;
      }

      final byte2 = _buffer[offset++];
      final masked = (byte2 & 0x80) != 0;
      final lengthCode = byte2 & 0x7F;
      if (masked) {
        _failFrameProtocol(generation, 'server-to-client frames must not be masked');
        return;
      }

      final isControl = opcode >= 0x8;
      if (isControl && !fin) {
        _failFrameProtocol(generation, 'control frames must not be fragmented');
        return;
      }

      var payloadLength = lengthCode;
      if (lengthCode == 126) {
        if (offset + 2 > _buffer.length) {
          _compactReceiveBuffer();
          return;
        }
        payloadLength = (_buffer[offset] << 8) | _buffer[offset + 1];
        offset += 2;
        if (payloadLength < 126) {
          _failFrameProtocol(generation, 'non-canonical 16-bit payload length');
          return;
        }
      } else if (lengthCode == 127) {
        if (offset + 8 > _buffer.length) {
          _compactReceiveBuffer();
          return;
        }
        // RFC 6455 reserves the most significant bit and limits lengths to
        // values representable by a signed 63-bit integer.
        if ((_buffer[offset] & 0x80) != 0) {
          _failFrameProtocol(generation, '64-bit payload length has its high bit set');
          return;
        }
        payloadLength = 0;
        for (var i = 0; i < 8; i++) {
          payloadLength = (payloadLength << 8) | _buffer[offset++];
          if (payloadLength > _maxIncomingPayloadLength) {
            _failFrameProtocol(generation, 'payload exceeds $_maxIncomingPayloadLength bytes');
            return;
          }
        }
        if (payloadLength < 65536) {
          _failFrameProtocol(generation, 'non-canonical 64-bit payload length');
          return;
        }
      }

      if (isControl && payloadLength > 125) {
        _failFrameProtocol(generation, 'control frame payload exceeds 125 bytes');
        return;
      }
      if (payloadLength > _maxIncomingPayloadLength) {
        _failFrameProtocol(generation, 'payload exceeds $_maxIncomingPayloadLength bytes');
        return;
      }

      if (offset + payloadLength > _buffer.length) {
        _compactReceiveBuffer();
        return;
      }

      final payload = _buffer.sublist(offset, offset + payloadLength);
      _bufferOffset = offset + payloadLength;

      // Control frames do not alter fragmentation state and may appear
      // between any two fragments of a data message.
      if (isControl) {
        if (opcode == 0x8) {
          if (payload.length == 1) {
            _failFrameProtocol(generation, 'close frame payload cannot be one byte');
            return;
          }
          if (payload.length >= 2) {
            final statusCode = (payload[0] << 8) | payload[1];
            final isStandardStatus = statusCode >= 1000 &&
                statusCode <= 1014 &&
                statusCode != 1004 &&
                statusCode != 1005 &&
                statusCode != 1006;
            final isApplicationStatus =
                statusCode >= 3000 && statusCode <= 4999;
            if (!isStandardStatus && !isApplicationStatus) {
              _failFrameProtocol(
                generation,
                'invalid close status code $statusCode',
              );
              return;
            }
            try {
              utf8.decode(payload.sublist(2), allowMalformed: false);
            } on FormatException {
              _failFrameProtocol(
                generation,
                'close reason is not valid UTF-8',
              );
              return;
            }
          }
        }
        _emitMessage(opcode, payload, generation);
        if (opcode == 0x8 || generation != _connectionGeneration ||
            _state != WSState.open) {
          return;
        }
        continue;
      }

      if (opcode == 0x0) {
        if (_fragmentOpcode == null) {
          _failFrameProtocol(generation, 'continuation frame without an active fragmented message');
          return;
        }
        if (_fragmentBuffer.length + payload.length >
            _maxIncomingPayloadLength) {
          _failFrameProtocol(generation, 'fragmented message exceeds $_maxIncomingPayloadLength bytes');
          return;
        }
        _fragmentBuffer.addAll(payload);
        if (fin) {
          final completedOpcode = _fragmentOpcode!;
          final completedPayload = List<int>.from(_fragmentBuffer);
          _fragmentBuffer.clear();
          _fragmentOpcode = null;
          _emitMessage(completedOpcode, completedPayload, generation);
        }
        continue;
      }

      // A new text/binary frame cannot begin until the previous fragmented
      // message has been completed.
      if (_fragmentOpcode != null) {
        _failFrameProtocol(generation, 'new data frame received before fragmented message completed');
        return;
      }

      if (fin) {
        _emitMessage(opcode, payload, generation);
      } else {
        _fragmentOpcode = opcode;
        _fragmentBuffer
          ..clear()
          ..addAll(payload);
      }
    }
  }

  /// Emits a message to appropriate stream based on opcode.
  ///
  /// Opcodes:
  /// - 0x1: Text message → emits as String
  /// - 0x2: Binary message → emits as Uint8List
  /// - 0x8: Close frame → closes connection
  /// - 0x9: Ping frame → responds with pong
  /// - 0xA: Pong frame → cancels pong timeout
  /// 处理收到的帧（在 _emitMessage 中）
  void _emitMessage(int opcode, List<int> payload, int generation) {
    if (generation != _connectionGeneration || _isManualClose) return;

    switch (opcode) {
      case 0x1: // Text
        try {
          final text = utf8.decode(payload, allowMalformed: false);
          _messageController.add(text);
        } on FormatException {
          _failFrameProtocol(generation, 'text message payload is not valid UTF-8');
        }
        break;

      case 0x2: // Binary
        _messageController.add(Uint8List.fromList(payload));
        break;

      case 0x8: // Close
        _handlePeerClose(payload, generation);
        break;

      case 0x9: // 收到服务器的 Ping → 立即回 Pong
        _enqueue(_buildFrame(0xA, payload)); // 回相同 payload 的 Pong（RFC 要求）
        break;

      case 0xA: // Only the matching Pong satisfies the outstanding Ping.
        final expected = _pendingPongPayload;
        if (expected != null && _listEquals(payload, expected)) {
          _pongTimeout?.cancel();
          _pongTimeout = null;
          _pendingPongPayload = null;
        }
        break;
    }
  }
  // =========================
  // Backpressure Queue Management
  // =========================

  /// Enqueues a frame for sending with backpressure handling.
  ///
  /// Frames are queued and sent sequentially to handle backpressure from the socket.
  void _enqueue(List<int> frame) {
    _sendQueue.add(frame);
    _flush();
  }

  /// Flushes the send queue, sending all pending frames sequentially.
  ///
  /// Only one flush operation runs at a time to ensure order and prevent race conditions.
  void _flush() async {
    final socket = _socket;
    final generation = _connectionGeneration;
    if (_isSending || socket == null) return;

    _isSending = true;
    try {
      while (_sendQueue.isNotEmpty) {
        // A flush started by an older connection must never consume frames
        // queued for a replacement socket.
        if (generation != _connectionGeneration ||
            !identical(socket, _socket)) {
          return;
        }

        final data = _sendQueue.removeAt(0);
        socket.add(data);
        await socket.flush();

        // The socket may have been replaced while flush() was awaiting I/O.
        if (generation != _connectionGeneration ||
            !identical(socket, _socket)) {
          return;
        }
      }
    } catch (_) {
      // Route send failures through the same one-shot disconnect handling.
      if (generation == _connectionGeneration &&
          identical(socket, _socket)) {
        _onClose(generation);
      }
    } finally {
      // An obsolete flush must not clear the sending flag of a newer flush.
      if (generation == _connectionGeneration &&
          identical(socket, _socket)) {
        _isSending = false;
      }
    }
  }

  // =========================
  // Public Send APIs
  // =========================

  /// Sends a text message to the WebSocket server.
  ///
  /// The message is automatically UTF-8 encoded and wrapped in a WebSocket frame.
  /// The frame is queued and sent with backpressure handling.
  ///
  /// Example:
  /// ```dart
  /// rxWs.sendText('Hello Server!');
  /// ```
  void sendText(String text) {
    if (_state != WSState.open) return;
    _enqueue(_buildFrame(0x1, utf8.encode(text)));
  }

  /// Sends binary data to the WebSocket server.
  ///
  /// The data is wrapped in a WebSocket binary frame and queued for transmission.
  ///
  /// Example:
  /// ```dart
  /// rxWs.sendBinary([0x01, 0x02, 0x03]);
  /// ```
  void sendBinary(List<int> data) {
    if (_state != WSState.open) return;
    _enqueue(_buildFrame(0x2, data));
  }

  /// Sends a ping frame to the server as a keepalive check.
  ///
  /// The client expects a pong response within 12 seconds. If no pong is received,
  /// the connection is considered dead and reconnection is triggered.
  ///
  /// Ping frames are empty (no payload).
  ///
  /// Example:
  /// ```dart
  /// rxWs.ping();
  /// ```
  void ping() {
    if (_state != WSState.open) return;
    // Use a per-Ping nonce so an unsolicited or stale Pong cannot satisfy
    // the heartbeat check for this request.
    final payload = List<int>.generate(
      8,
      (_) => Random.secure().nextInt(256),
    );
    _pendingPongPayload = payload;
    _enqueue(_buildFrame(0x9, payload));
    _startPongTimeout(_connectionGeneration, payload);
  }

  /// Constructs a WebSocket frame with proper encoding.
  ///
  /// Frame structure:
  /// - FIN bit (1 bit) + opcode (4 bits)
  /// - MASK bit (1 bit) + payload length (7 bits) or extended
  /// - Masking key (4 bytes, for client-to-server)
  /// - Payload (masked XOR with masking key)
  ///
  /// All frames from client to server must be masked per RFC 6455.
  ///
  /// Parameters:
  ///   - [opcode]: Frame opcode (0x1=text, 0x2=binary, 0x9=ping, 0xA=pong, 0x8=close)
  ///   - [payload]: Frame payload data
  ///
  /// Returns: Complete WebSocket frame as a list of integers
  List<int> _buildFrame(int opcode, List<int> payload) {
    final frame = <int>[];

    // First byte: FIN (1) + RSV (3 zeros) + opcode (4)
    frame.add(0x80 | opcode);

    // Payload length and extended payload length
    final maskBit = 0x80; // Mask bit for client-to-server frames
    final length = payload.length;

    if (length <= 125) {
      frame.add(maskBit | length);
    } else if (length <= 65535) {
      // 16-bit extended payload length
      frame.add(maskBit | 126);
      frame.add((length >> 8) & 0xFF);
      frame.add(length & 0xFF);
    } else {
      // 64-bit extended payload length
      frame.add(maskBit | 127);
      for (int i = 7; i >= 0; i--) {
        frame.add((length >> (8 * i)) & 0xFF);
      }
    }

    // Generate random 4-byte masking key
    final maskKey = List.generate(4, (_) => Random.secure().nextInt(256));
    frame.addAll(maskKey);

    // Mask payload: XOR each byte with corresponding masking key byte
    for (int i = 0; i < payload.length; i++) {
      frame.add(payload[i] ^ maskKey[i % 4]);
    }

    return frame;
  }

  // =========================
  // Heartbeat & Keepalive
  // =========================

  /// Starts the heartbeat mechanism (sends ping every 25 seconds).
  ///
  /// The heartbeat helps detect dead connections and keeps the connection alive
  /// by sending periodic ping frames to the server.
  void _startHeartbeat(int generation) {
    _heartbeat?.cancel();
    _heartbeat = Timer.periodic(const Duration(seconds: 25), (_) {
      // A timer belongs to the connection that created it. Even if a canceled
      // callback was already queued, it must not ping a replacement socket.
      if (generation == _connectionGeneration &&
          _state == WSState.open &&
          !_isManualClose) {
        ping();
      }
    });
  }

  /// Starts a generation-bound timeout for the matching Pong (12 seconds).
  ///
  /// A timeout from an older connection must never close a replacement socket.
  void _startPongTimeout(int generation, List<int> expectedPayload) {
    _pongTimeout?.cancel();
    _pongTimeout = Timer(const Duration(seconds: 12), () {
      if (generation != _connectionGeneration ||
          _isManualClose ||
          !identical(_pendingPongPayload, expectedPayload)) {
        return;
      }
      _pendingPongPayload = null;
      // Treat a missed Pong like a socket-level disconnect so onClose is
      // emitted exactly once before automatic reconnection starts.
      _onClose(generation);
    });
  }

  bool _listEquals(List<int> a, List<int> b) {
    if (a.length != b.length) return false;
    for (var i = 0; i < a.length; i++) {
      if (a[i] != b[i]) return false;
    }
    return true;
  }

  // =========================
  // Reconnection Logic
  // =========================

  /// Handles reconnection with exponential backoff.
  ///
  /// Reconnection strategy:
  /// - Uses exponential backoff: delay = 2^retry seconds (clamped to 1~30s)
  /// - Respects [maxRetry] limit
  /// - If [autoReconnect] is disabled or user manually closed, no reconnection is attempted
  /// - Exponential backoff prevents overwhelming the server
  void _reconnect() {
    try {
      // Do not schedule duplicate retries or reconnect after a manual close.
      if (!autoReconnect ||
          _isManualClose ||
          (_reconnectTimer?.isActive ?? false)) {
        return;
      }

      // Invalidate every callback belonging to the failed socket before cleanup.
      ++_connectionGeneration;

      // Clean up all old resources
      _cleanup();

      _setState(WSState.closed);

      if (_retry >= maxRetry) {
        return; // Max retries reached
      }

      final delay = pow(2, _retry).clamp(1, 30).toInt();
      _retry++;

      // A Timer can be canceled when the user closes the client or reconnects
      // manually, preventing a stale delayed callback from reopening the socket.
      _reconnectTimer = Timer(Duration(seconds: delay), () {
        _reconnectTimer = null;
        if (!_isManualClose) {
          final scheme = _useTLS ? "wss" : "ws";
          connect("$scheme://$_host:$_port$_path", headers: headers);
        }
      });
    } catch (e) {
      _onErrorController.add(e);
      // Keep the fallback retry cancelable, just like the normal retry path.
      if (!_isManualClose && autoReconnect) {
        _reconnectTimer?.cancel();
        _reconnectTimer = Timer(const Duration(seconds: 3), () {
          _reconnectTimer = null;
          if (!_isManualClose && autoReconnect) {
            _reconnect();
          }
        });
      }
    }
  }

  /// Cleans up all internal resources (sockets, timers, queues, buffers).
  ///
  /// This is called before reconnection or during shutdown to ensure no
  /// resource leaks or orphaned timers.
  void _cleanup() {
    _heartbeat?.cancel();
    _pongTimeout?.cancel();
    _handshakeTimeout?.cancel();
    _handshakeTimeout = null;
    _heartbeat = null;
    _pongTimeout = null;
    _pendingPongPayload = null;
    try {
      _socket?.destroy();
    } catch (_) {}
    _socket = null;
    _buffer = Uint8List(0);
    _bufferOffset = 0;
    _sendQueue.clear();
    _fragmentBuffer.clear();
    _fragmentOpcode = null;
    _isSending = false;

    final closeCompleter = _closeHandshakeCompleter;
    if (closeCompleter != null && !closeCompleter.isCompleted) {
      closeCompleter.complete();
    }
    _closeHandshakeCompleter = null;
  }

  // =========================
  // Graceful Shutdown
  // =========================

  /// Gracefully closes the WebSocket connection without a status code.
  ///
  /// Sends an empty Close frame and waits briefly for the peer's response.
  void close() => _closeWithPayload(const <int>[]);

  /// Gracefully closes the WebSocket connection with [code] and [reason].
  ///
  /// The status code must be a sendable RFC 6455 code: 1000–1014 excluding
  /// 1004, 1005 and 1006, or an application/private code from 3000–4999.
  /// The UTF-8 encoded [reason] must not exceed 123 bytes.
  ///
  /// Throws [ArgumentError] before changing connection state when the supplied
  /// code or reason is invalid.
  void closeWithCode(int code, [String? reason]) {
    final isStandardCode = code >= 1000 &&
        code <= 1014 &&
        code != 1004 &&
        code != 1005 &&
        code != 1006;
    final isApplicationCode = code >= 3000 && code <= 4999;
    if (!isStandardCode && !isApplicationCode) {
      throw ArgumentError.value(code, 'code', 'Invalid WebSocket close code.');
    }

    final reasonBytes = utf8.encode(reason ?? '');
    if (reasonBytes.length > 123) {
      throw ArgumentError.value(
        reason,
        'reason',
        'The UTF-8 encoded close reason must not exceed 123 bytes.',
      );
    }

    _closeWithPayload(<int>[
      (code >> 8) & 0xFF,
      code & 0xFF,
      ...reasonBytes,
    ]);
  }

  /// Performs the graceful close handshake using the supplied Close payload.
  ///
  /// State transitions: open → closing → closed
  void _closeWithPayload(List<int> closePayload) {
    if (_isManualClose) return;

    _isManualClose = true;
    final generation = _connectionGeneration;
    final socket = _socket;
    final wasOpen = _state == WSState.open;

    _reconnectTimer?.cancel();
    _reconnectTimer = null;
    _handshakeTimeout?.cancel();
    _handshakeTimeout = null;
    _heartbeat?.cancel();
    _pongTimeout?.cancel();
    _heartbeat = null;
    _pongTimeout = null;
    _pendingPongPayload = null;

    _setState(WSState.closing);
    _sendQueue.clear();

    // A WebSocket Close frame is valid only after the HTTP Upgrade succeeds.
    if (socket == null || !wasOpen ||
        generation != _connectionGeneration || _closeEventEmitted) {
      try {
        socket?.destroy();
      } catch (_) {}
      _completeManualClose(generation);
      return;
    }

    _closeHandshakeCompleter = Completer<void>();
    _finishManualClose(socket, generation, closePayload);
  }

  Future<void> _finishManualClose(
    Socket socket,
    int generation,
    List<int> closePayload,
  ) async {
    final closeCompleter = _closeHandshakeCompleter;
    try {
      socket.add(_buildFrame(0x8, closePayload));
      await socket.flush().timeout(const Duration(seconds: 2));
      // Give the peer a bounded window to answer our Close frame. Capture the
      // completer so a replacement connect() cannot turn this into a null read.
      if (closeCompleter != null) {
        await closeCompleter.future.timeout(
          const Duration(seconds: 2),
          onTimeout: () {},
        );
      }
      await socket.close().timeout(const Duration(seconds: 2));
    } catch (_) {
      try {
        socket.destroy();
      } catch (_) {}
    } finally {
      _completeManualClose(generation);
    }
  }

  void _completeManualClose(int generation) {
    if (generation != _connectionGeneration) return;
    final completer = _closeHandshakeCompleter;
    if (completer != null && !completer.isCompleted) completer.complete();
    _closeHandshakeCompleter = null;
    _setState(WSState.closed);
    _emitCloseEvent();
    _cleanup();
  }

  Future<void> _handlePeerClose(List<int> payload, int generation) async {
    if (generation != _connectionGeneration) return;

    if (_isManualClose) {
      final completer = _closeHandshakeCompleter;
      if (completer != null && !completer.isCompleted) completer.complete();
      return;
    }

    if (_state != WSState.open) return;

    final socket = _socket;
    _setState(WSState.closing);
    _heartbeat?.cancel();
    _pongTimeout?.cancel();
    _heartbeat = null;
    _pongTimeout = null;

    try {
      // RFC 6455 requires a close response when the peer initiates shutdown.
      if (socket != null) {
        socket.add(_buildFrame(0x8, payload));
        await socket.flush().timeout(const Duration(seconds: 2));
      }
    } catch (_) {
      // The disconnect lifecycle below still performs cleanup/reconnect.
    } finally {
      if (generation == _connectionGeneration) {
        _onClose(generation);
      }
    }
  }

  /// Emits at most one close event for the current connection.
  void _emitCloseEvent() {
    if (_closeEventEmitted) return;
    _closeEventEmitted = true;
    if (!_onCloseController.isClosed) {
      _onCloseController.add(null);
    }
  }

  /// Handles socket close event and triggers reconnection if appropriate.
  ///
  /// This is called when the socket reports it's done (connection lost),
  /// as opposed to [close()] which is user-initiated.
  void _onClose(int generation) {
    // Ignore late close notifications from sockets superseded by a newer attempt.
    if (generation != _connectionGeneration) return;

    // Socket onDone/onError can both fire for one shutdown.
    if (_closeEventEmitted) return;

    final closeCompleter = _closeHandshakeCompleter;
    if (closeCompleter != null && !closeCompleter.isCompleted) {
      closeCompleter.complete();
    }

    _heartbeat?.cancel();
    _pongTimeout?.cancel();

    _emitCloseEvent();

    // Reconnect only when enabled; otherwise finish the disconnect cleanup.
    if (!_isManualClose && autoReconnect) {
      _reconnect();
    } else {
      _setState(WSState.closed);
      _cleanup();
    }
  }
}
