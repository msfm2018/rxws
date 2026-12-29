import 'dart:async';
import 'package:web/web.dart' as web;
import 'dart:convert';
import 'dart:js_interop';
import 'dart:math';
import 'ws_client.dart';

class WsClientWeb implements WsClient {
  web.WebSocket? _ws;
  bool _isConnected = false;

  // 重连相关配置与状态
  final bool autoReconnect;
  final int maxRetry;
  int _retryCount = 0;
  bool _isManualClose = false;
  Timer? _reconnectTimer;
  Timer? _connectTimeoutTimer;
  Timer? _heartbeatTimer;
  Timer? _pongTimeoutTimer;
  String? _lastUrl;

  // 保存旧连接的订阅，防止旧连接异步触发 onClose 污染新连接状态
  final List<StreamSubscription> _subscriptions = [];

  final _onOpen = StreamController<void>.broadcast();
  final _onClose = StreamController<void>.broadcast();
  final _onMessage = StreamController<dynamic>.broadcast();
  final _onError = StreamController<dynamic>.broadcast();
  final _stateController = StreamController<WSState>.broadcast();

  // 心跳配置
  static const Duration _heartbeatInterval = Duration(seconds: 25);
  static const Duration _pongTimeout = Duration(seconds: 12);

  WsClientWeb({
    this.autoReconnect = true,
    this.maxRetry = 10,
  });

  void _setState(WSState s) {
    if (!_stateController.isClosed) {
      _stateController.add(s);
    }
  }

  @override
  bool get isConnected => _isConnected && _ws?.readyState == web.WebSocket.OPEN;

  @override
  Future<void> connect(String url) async {
    _lastUrl = url;
    _isManualClose = false;
    _reconnectTimer?.cancel();
    _cleanUpCurrentSocket(); // 先彻底清理旧连接及监听，防止状态覆盖

    _setState(WSState.connecting);

    try {
      final socket = web.WebSocket(url);
      socket.binaryType = 'arraybuffer'; // 统一二进制接收格式
      _ws = socket;

      // 连接超时保护（10秒）
      _connectTimeoutTimer = Timer(const Duration(seconds: 10), () {
        if (socket.readyState == web.WebSocket.CONNECTING) {
          socket.close();
          _handleDisconnect('Connection timeout');
        }
      });

      _subscriptions.add(socket.onOpen.listen((_) {
        _connectTimeoutTimer?.cancel();
        _retryCount = 0; // 连接成功，重置重试次数
        _isConnected = true;
        _setState(WSState.open);
        _onOpen.add(null);
        _startHeartbeat(); // 连接成功后启动心跳
      }));

      _subscriptions.add(socket.onMessage.listen((web.MessageEvent event) {
        final data = event.data;
        if (data.isA<JSString>()) {
          final text = (data as JSString).toDart;
          _handleIncomingMessage(text); // 处理应用层 pong
          _onMessage.add(text);
        } else if (data.isA<JSArrayBuffer>()) {
          _onMessage.add((data as JSArrayBuffer).toDart.asUint8List());
        } else {
          _onMessage.add(data);
        }
      }));

      _subscriptions.add(socket.onClose.listen((web.CloseEvent event) {
        _connectTimeoutTimer?.cancel();
        _handleDisconnect();
      }));

      _subscriptions.add(socket.onError.listen((web.Event event) {
        _connectTimeoutTimer?.cancel();
        _onError.add('WebSocket error occurred');
        // 部分浏览器触发 error 后可能不会立即触发 close，确保进入断开重连流程
        if (socket.readyState == web.WebSocket.CLOSED ||
            socket.readyState == web.WebSocket.CLOSING) {
          _handleDisconnect();
        }
      }));
    } catch (e) {
      _onError.add(e);
      _handleDisconnect();
    }
  }

  /// 处理收到的消息，识别应用层 pong
  void _handleIncomingMessage(String text) {
    try {
      final map = jsonDecode(text);
      if (map is Map && map['type'] == 'pong') {
        _pongTimeoutTimer?.cancel();
        _pongTimeoutTimer = null;
      }
    } catch (_) {
      // 非 JSON 消息忽略
    }
  }

  /// 启动应用层心跳（兼容服务端 {"type":"ping"} / {"type":"pong"}）
  void _startHeartbeat() {
    _heartbeatTimer?.cancel();
    _heartbeatTimer = Timer.periodic(_heartbeatInterval, (_) {
      if (!isConnected || _isManualClose) return;
      try {
        // 发送应用层 ping（服务端已支持）
        _ws?.send(jsonEncode({'type': 'ping'}).toJS);
        _startPongTimeout();
      } catch (e) {
        _onError.add('Heartbeat send failed: $e');
      }
    });
  }

  void _startPongTimeout() {
    _pongTimeoutTimer?.cancel();
    _pongTimeoutTimer = Timer(_pongTimeout, () {
      // 超时未收到 pong，视为死连接
      if (!_isManualClose) {
        _handleDisconnect('Pong timeout');
      }
    });
  }

  void _handleDisconnect([String? errorReason]) {
    if (errorReason != null) {
      _onError.add(errorReason);
    }

    // 避免重复触发断开逻辑
    if (_isConnected || _ws != null) {
      _cleanUpCurrentSocket();
      _setState(WSState.closed);
      _onClose.add(null);
    }

    // 触发自动重连
    if (!_isManualClose && autoReconnect && _lastUrl != null) {
      _scheduleReconnect();
    }
  }

  void _scheduleReconnect() {
    if (_reconnectTimer?.isActive ?? false) return;
    if (_retryCount >= maxRetry) return;

    final delaySeconds = pow(2, _retryCount).clamp(1, 30).toInt();
    _retryCount++;

    _reconnectTimer = Timer(Duration(seconds: delaySeconds), () {
      if (!_isManualClose && _lastUrl != null) {
        connect(_lastUrl!);
      }
    });
  }

  void _cleanUpCurrentSocket() {
    _connectTimeoutTimer?.cancel();
    _heartbeatTimer?.cancel();
    _pongTimeoutTimer?.cancel();
    _heartbeatTimer = null;
    _pongTimeoutTimer = null;

    for (final sub in _subscriptions) {
      sub.cancel();
    }
    _subscriptions.clear();

    try {
      _ws?.close();
    } catch (_) {}
    _ws = null;
    _isConnected = false;
  }

  @override
  void send(String data) {
    if (isConnected) {
      _ws?.send(data.toJS);
    } else {
      _onError.add('WebSocket is not connected');
    }
  }

  @override
  void sendJson(Map<String, dynamic> json) {
    send(jsonEncode(json));
  }

  @override
  void close() {
    _isManualClose = true;
    _reconnectTimer?.cancel();
    _setState(WSState.closing);
    _cleanUpCurrentSocket();
    _setState(WSState.closed);
    _onClose.add(null);
  }

  @override
  void closeWithCode(int code, [String? reason]) {
    // Match the browser WebSocket API's portable close-code range.
    if (code != 1000 && (code < 3000 || code > 4999)) {
      throw ArgumentError.value(
        code,
        'code',
        'Use 1000 or an application close code from 3000 to 4999.',
      );
    }
    if (utf8.encode(reason ?? '').length > 123) {
      throw ArgumentError.value(
        reason,
        'reason',
        'The UTF-8 encoded close reason must not exceed 123 bytes.',
      );
    }

    _isManualClose = true;
    _reconnectTimer?.cancel();
    _setState(WSState.closing);
    try {
      _ws?.close(code, reason ?? "");
    } catch (error) {
      _onError.add(error);
    }
    _cleanUpCurrentSocket();
    _setState(WSState.closed);
    _onClose.add(null);
  }

  @override
  Stream<WSState> get onState => _stateController.stream;

  @override
  Stream<void> get onOpen => _onOpen.stream;

  @override
  Stream<void> get onClose => _onClose.stream;

  @override
  Stream<dynamic> get onMessage => _onMessage.stream;

  @override
  Stream<dynamic> get onError => _onError.stream;

  void dispose() {
    _isManualClose = true;
    _reconnectTimer?.cancel();
    _cleanUpCurrentSocket();
    _onOpen.close();
    _onClose.close();
    _onMessage.close();
    _onError.close();
    _stateController.close();
  }
}

WsClient createClient() => WsClientWeb();
