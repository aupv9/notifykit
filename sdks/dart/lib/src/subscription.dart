part of 'client.dart';

/// A connection opened.
class OpenInfo {
  const OpenInfo({required this.position, this.resumedFrom});

  /// The stream's position: everything after it will be delivered.
  final String position;

  /// The cursor this connection resumed after. `null` on a fresh start, and
  /// after the server rejected the cursor: notifications may have been
  /// missed then, so reload the inbox.
  final String? resumedFrom;

  @override
  String toString() =>
      'OpenInfo(position: $position, resumedFrom: $resumedFrom)';
}

/// The connection ended or failed; the next attempt starts after [delay].
class ReconnectInfo {
  const ReconnectInfo(
      {required this.attempt, required this.delay, required this.error});

  /// Consecutive attempts since the last connection opened (1, 2, …).
  final int attempt;
  final Duration delay;

  /// Why the previous connection ended or failed.
  final NotifyKitException error;

  @override
  String toString() =>
      'ReconnectInfo(attempt: $attempt, delay: $delay, error: $error)';
}

/// What [NotifyKit.subscribe] was given.
class SubscriptionOptions {
  const SubscriptionOptions({
    this.cursor,
    this.onOpen,
    this.onReconnecting,
    this.onClose,
    this.idleTimeout = const Duration(seconds: 45),
    this.pingInterval = const Duration(seconds: 15),
    this.initialDelay = const Duration(seconds: 1),
    this.maxDelay = const Duration(seconds: 30),
  });

  final String? cursor;
  final void Function(OpenInfo info)? onOpen;
  final void Function(ReconnectInfo info)? onReconnecting;
  final void Function(NotifyKitException? error)? onClose;
  final Duration idleTimeout;
  final Duration pingInterval;
  final Duration initialDelay;
  final Duration maxDelay;
}

/// How a connection ended, and so what to do next.
sealed class _Outcome {}

/// Try again after a backoff; [opened] if the connection had worked.
final class _Retry extends _Outcome {
  _Retry(this.error, {required this.opened});
  final NotifyKitException error;
  final bool opened;
}

/// Credentials expired: reconnect at once with a fresh token.
final class _Reauthenticate extends _Outcome {}

final class _Unauthorized extends _Outcome {
  _Unauthorized(this.error);
  final ApiException error;
}

final class _CursorRejected extends _Outcome {
  _CursorRejected(this.error);
  final ApiException error;
}

final class _Fatal extends _Outcome {
  _Fatal(this.error);
  final NotifyKitException error;
}

final class _Closed extends _Outcome {}

Subscription _startSubscription(
  NotifyKit client,
  SubscriptionOptions options, {
  required Connector connector,
  required bool sendsHeaders,
}) {
  final subscription = Subscription._(client, options, connector, sendsHeaders);
  subscription._run().catchError((Object err) {
    subscription
        ._finish(NotifyKitException('subscription failed: $err', cause: err));
  });
  return subscription;
}

/// A live stream of the authenticated user's notifications over a
/// WebSocket.
///
/// Reconnects on its own (backing off exponentially) and resumes after the
/// last cursor, so durable notifications are neither lost nor repeated;
/// ephemeral ones sent while disconnected are lost. Before the token
/// expires it sends a fresh one over the open socket; if that fails, the
/// server closes the socket at expiry and the subscription reconnects with
/// a fresh token.
class Subscription {
  Subscription._(
      this._client, this._options, this._connector, this._sendsHeaders)
      : _cursor = (_options.cursor?.isEmpty ?? true) ? null : _options.cursor;

  final NotifyKit _client;
  final SubscriptionOptions _options;
  final Connector _connector;
  final bool _sendsHeaders;
  final _controller = StreamController<NotifyKitNotification>(sync: true);
  String? _cursor;
  bool _closed = false;
  _Connection? _connection;
  Completer<void>? _pause;

  /// Consecutive attempts that never opened: drives the backoff.
  int _failures = 0;

  /// Reconnects since the last open, for [ReconnectInfo.attempt].
  int _attempts = 0;

  /// The notifications, in order. Single-subscription: listen once. Ends
  /// when the subscription closes; an error that ended it (a token
  /// rejected twice, 403, …) comes first as an error event.
  Stream<NotifyKitNotification> get notifications => _controller.stream;

  /// The last position received: the cursor of the last durable
  /// notification delivered, or the stream's starting position. Save it to
  /// resume later with `subscribe(cursor: …)`.
  String? get cursor => _cursor;

  bool get isClosed => _closed;

  /// Stops for good: nothing is delivered after this returns, and
  /// `onClose` is called without an error. Calling it again does nothing.
  Future<void> close() async => _finish(null);

  void _finish(NotifyKitException? error) {
    if (_closed) return;
    _closed = true;
    _connection?.end(_Closed());
    final pause = _pause;
    if (pause != null && !pause.isCompleted) pause.complete();
    _pause = null;
    _safely(() => _options.onClose?.call(error));
    if (error != null) _controller.addError(error);
    _controller.close().ignore();
  }

  Future<void> _run() async {
    var forceRefresh = false;
    var rejectedOnce = false;
    while (!_closed) {
      final outcome = await _connect(forceRefresh);
      if (_closed || outcome is _Closed) return;
      forceRefresh = false;
      var delay = Duration.zero;
      final NotifyKitException error;
      switch (outcome) {
        case _Fatal(error: final fatal):
          _finish(fatal);
          return;
        case _Unauthorized(error: final rejected):
          // Once with a fresh token; twice in a row means it won't work.
          if (rejectedOnce || !_client._refreshableToken) {
            _finish(rejected);
            return;
          }
          forceRefresh = true;
          error = rejected;
        case _Reauthenticate():
          forceRefresh = true;
          error = NotifyKitException(
              'credentials expired; reconnecting with a fresh token');
        case _CursorRejected(error: final rejected):
          _cursor = null;
          error = rejected;
        case _Retry(error: final failure, :final opened):
          if (opened) _failures = 0;
          delay =
              backoff(_options.initialDelay, _failures++, _options.maxDelay);
          error = failure;
        case _Closed():
          return;
      }
      rejectedOnce = outcome is _Unauthorized;
      _attempts++;
      final info =
          ReconnectInfo(attempt: _attempts, delay: delay, error: error);
      _safely(() => _options.onReconnecting?.call(info));
      if (delay > Duration.zero && !_closed) await _sleep(delay);
    }
  }

  Future<void> _sleep(Duration delay) {
    final pause = Completer<void>();
    _pause = pause;
    Timer(delay, () {
      if (!pause.isCompleted) pause.complete();
      if (identical(_pause, pause)) _pause = null;
    });
    return pause.future;
  }

  /// One connection, from the handshake to its end.
  Future<_Outcome> _connect(bool forceRefresh) async {
    final resumedFrom = _cursor;
    final String? token;
    try {
      token = await _client._resolveToken(forceRefresh: forceRefresh);
    } catch (err) {
      return _Retry(
          NotifyKitException('token provider failed: $err', cause: err),
          opened: false);
    }
    if (_closed) return _Closed();
    final WebSocketChannel channel;
    try {
      channel = await _connector(
        _streamUri(token, resumedFrom),
        _sendsHeaders ? _client._credentialHeaders(token) : const {},
        _client.timeout,
      );
    } on HandshakeRejected catch (err) {
      return _classify(err.error);
    } on HandshakeFailed catch (err) {
      if (_closed) return _Closed();
      return _probe(token, resumedFrom, err);
    } on NotifyKitException catch (err) {
      return _Retry(err, opened: false);
    } on Exception catch (err) {
      return _Retry(
          ConnectionException('WebSocket connection failed: $err', cause: err),
          opened: false);
    }
    if (_closed) {
      channel.sink.close(1000).ignore();
      return _Closed();
    }
    final connection = _Connection(this, channel, token, resumedFrom);
    _connection = connection;
    return connection.run();
  }

  Uri _streamUri(String? token, String? cursor) {
    final base = _client.baseUri;
    final dev = _client.devIdentity;
    final query = {
      if (cursor != null) 'last_event_id': cursor,
      if (!_sendsHeaders && token != null && token.isNotEmpty)
        'access_token': token,
      if (!_sendsHeaders && dev != null) ...{
        'tenant': dev.tenantId,
        'user': dev.userId,
      },
    };
    return base.replace(
      scheme: base.scheme == 'https' ? 'wss' : 'ws',
      path: '${base.path}/v1/ws',
      queryParameters: query.isEmpty ? null : query,
    );
  }

  _Outcome _classify(ApiException error) {
    if (error.status == 401) return _Unauthorized(error);
    if (error.status == 400 && error.code == 'invalid_last_event_id') {
      return _CursorRejected(error);
    }
    if (error.retryable) return _Retry(error, opened: false);
    return _Fatal(error);
  }

  /// Browsers hide why a handshake failed. Ask the same questions over HTTP
  /// with the same credentials: are they accepted, and is the cursor one
  /// the server can read (the inbox parses `before` exactly like
  /// `last_event_id`)?
  Future<_Outcome> _probe(
      String? token, String? cursor, HandshakeFailed failure) async {
    final http.Response response;
    try {
      response = await _client._send(
        'GET',
        _client._url('/v1/inbox', {
          'limit': '1',
          if (cursor != null) 'before': cursor,
        }),
        token: token,
      );
    } on NotifyKitException catch (err) {
      return _Retry(err, opened: false);
    }
    if (response.statusCode >= 200 && response.statusCode < 300) {
      return _Retry(ConnectionException('$failure', cause: failure.cause),
          opened: false);
    }
    final error = ApiException.fromBody(
      response.statusCode,
      utf8.decode(response.bodyBytes, allowMalformed: true),
      reason: response.reasonPhrase,
    );
    if (error.status == 400 && error.code == 'invalid_cursor') {
      return _CursorRejected(
          ApiException(400, 'invalid_last_event_id', error.message));
    }
    return _classify(error);
  }

  void _opened(String position, String? resumedFrom) {
    _failures = 0;
    _attempts = 0;
    final info = OpenInfo(position: position, resumedFrom: resumedFrom);
    _safely(() => _options.onOpen?.call(info));
  }

  void _deliver(NotifyKitNotification notification) {
    if (!_closed) _controller.add(notification);
  }

  /// A throwing callback must not break the stream; report it like an
  /// uncaught error.
  void _safely(void Function() callback) {
    try {
      callback();
    } catch (err, stack) {
      Zone.current.handleUncaughtError(err, stack);
    }
  }
}

/// One WebSocket, from `hello` to close.
class _Connection {
  _Connection(
      this._subscription, this._channel, this._token, this._resumedFrom);

  final Subscription _subscription;
  final WebSocketChannel _channel;
  final String? _resumedFrom;
  final _done = Completer<_Outcome>();
  String? _token;
  StreamSubscription<Object?>? _messages;
  Timer? _idle;
  Timer? _ping;
  Timer? _renewal;
  bool _open = false;
  bool _reauthenticate = false;

  /// A token sent with `authenticate`, until the server answers.
  String? _renewing;

  SubscriptionOptions get _options => _subscription._options;

  Future<_Outcome> run() {
    _arm();
    // At least three pings per idle timeout, so a quiet but healthy
    // connection never looks dead.
    final third = _options.idleTimeout ~/ 3;
    final interval =
        _options.pingInterval < third ? _options.pingInterval : third;
    _ping = Timer.periodic(interval, (_) => _send(ClientFrame.ping()));
    _messages = _channel.stream.listen(
      _onMessage,
      onError: (Object err) => end(_Retry(
          ConnectionException('connection failed: $err', cause: err),
          opened: _open)),
      onDone: _onDone,
      cancelOnError: true,
    );
    return _done.future;
  }

  /// Ends this connection (once): stops its timers, closes the socket.
  void end(_Outcome outcome) {
    if (_done.isCompleted) return;
    // First: closing the socket may report its end synchronously.
    _done.complete(outcome);
    _idle?.cancel();
    _ping?.cancel();
    _renewal?.cancel();
    _channel.sink.close(outcome is _Closed ? 1000 : null).ignore();
    _messages?.cancel().ignore();
  }

  /// Nothing at all, not even a pong, for the idle timeout: the connection
  /// is dead even if the socket doesn't know it yet.
  void _arm() {
    _idle?.cancel();
    _idle = Timer(_options.idleTimeout, () {
      end(_Retry(
        ConnectionException(
            'no data for ${_options.idleTimeout.inMilliseconds} ms'),
        opened: _open,
      ));
    });
  }

  void _send(String frame) {
    if (_done.isCompleted) return;
    try {
      _channel.sink.add(frame);
    } on StateError {
      // Closing; the outcome is on its way.
    }
  }

  void _onMessage(Object? message) {
    if (_done.isCompleted) return;
    _arm();
    if (message is! String) return;
    final ServerFrame frame;
    try {
      frame = ServerFrame.parse(message);
    } on Exception catch (err) {
      end(_Retry(NotifyKitException('undecodable frame: $err', cause: err),
          opened: _open));
      return;
    }
    switch (frame) {
      case HelloFrame(:final position):
        if (position.isNotEmpty) _subscription._cursor = position;
        _markOpen();
      case NotificationFrame(:final notification):
        _markOpen();
        if (notification.cursor case final cursor?) {
          _subscription._cursor = cursor;
        }
        _subscription._deliver(notification);
      case ReauthenticateFrame():
        _reauthenticate = true;
      case AuthenticatedFrame():
        _token = _renewing ?? _token;
        _renewing = null;
        _scheduleRenewal();
      case ErrorFrame():
        // A refused renewal: the server closes with 4001 at expiry, and
        // the subscription reconnects with a fresh token then.
        _renewing = null;
      case PongFrame():
      case UnknownFrame():
        break;
    }
  }

  void _markOpen() {
    if (_open) return;
    _open = true;
    _subscription._opened(_subscription._cursor ?? '', _resumedFrom);
    _scheduleRenewal();
  }

  void _onDone() {
    final code = _channel.closeCode;
    if (code == CloseCode.tokenExpired || _reauthenticate) {
      end(_Reauthenticate());
      return;
    }
    final reason = _channel.closeReason ?? '';
    final message = code == null
        ? 'the connection closed'
        : 'the server closed the connection ($code${reason.isEmpty ? '' : ': $reason'})';
    end(_Retry(ConnectionException(message), opened: _open));
  }

  /// Renews at `exp − min(60 s, lifetime / 2)`.
  void _scheduleRenewal() {
    _renewal?.cancel();
    final token = _token;
    final expiry = token == null ? null : jwtExpiry(token);
    if (expiry == null) return;
    final lifetime = expiry.difference(DateTime.now());
    if (lifetime <= Duration.zero) return;
    const cap = Duration(seconds: 60);
    final half = lifetime ~/ 2;
    final margin = half < cap ? half : cap;
    _renewal = Timer(lifetime - margin, () => _renew(expiry));
  }

  Future<void> _renew(DateTime current) async {
    bool later(String? token) =>
        token != null && (jwtExpiry(token)?.isAfter(current) ?? false);
    String? fresh;
    try {
      fresh = await _subscription._client._resolveToken(forceRefresh: false);
      if (!later(fresh)) {
        fresh = await _subscription._client._resolveToken(forceRefresh: true);
      }
    } catch (_) {
      return; // reconnecting at expiry will ask again
    }
    if (_done.isCompleted || !later(fresh)) return;
    _renewing = fresh;
    _send(ClientFrame.authenticate(fresh!));
  }
}
