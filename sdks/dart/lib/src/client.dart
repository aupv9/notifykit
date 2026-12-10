import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;
import 'package:web_socket_channel/web_socket_channel.dart';

import 'connect.dart';
import 'connect_web.dart' if (dart.library.io) 'connect_io.dart' as platform;
import 'errors.dart';
import 'types.dart';
import 'frames.dart';
import 'jwt.dart';
import 'util.dart';

part 'subscription.dart';

/// Returns a bearer token. Called before every request and every stream
/// connection, so return a cached token while it is valid. [forceRefresh]
/// is set after the server rejected or expired the previous one.
typedef TokenProvider = FutureOr<String> Function({required bool forceRefresh});

/// Dev auth mode only: the identity to claim. The server trusts it blindly,
/// so it never works against a server in JWT mode.
class DevIdentity {
  const DevIdentity({required this.tenantId, required this.userId});
  final String tenantId;
  final String userId;
}

const _retryBase = Duration(milliseconds: 500);
const _retryMax = Duration(seconds: 8);

/// A NotifyKit server client.
///
/// ```dart
/// final notify = NotifyKit(baseUrl: 'https://notify.example.com', token: serviceToken);
/// await notify.publish(PublishRequest(
///   tenantId: 'acme',
///   target: Target.user('alice'),
///   eventType: 'ORDER_COMPLETED',
///   deliveryMode: DeliveryMode.durable,
///   payload: {'orderId': 'SO123'},
/// ));
/// ```
class NotifyKit {
  /// [baseUrl] is where the server is, without `/v1`. Give a [token] (a
  /// service token for publishing, a user token for inboxes and streams),
  /// a [tokenProvider], or, for a server in dev auth mode, a [devIdentity].
  /// [headers] go with every request (and, outside browsers, with stream
  /// handshakes). [timeout] applies to each attempt; requests safe to
  /// repeat are retried up to [maxRetries] times.
  NotifyKit({
    required String baseUrl,
    String? token,
    TokenProvider? tokenProvider,
    this.devIdentity,
    http.Client? httpClient,
    Map<String, String> headers = const {},
    this.timeout = const Duration(seconds: 10),
    int maxRetries = 2,
  })  : assert(token == null || tokenProvider == null,
            'give a token or a tokenProvider, not both'),
        baseUri = _parseBase(baseUrl),
        _token = token,
        _tokenProvider = tokenProvider,
        _http = httpClient ?? http.Client(),
        _ownsHttp = httpClient == null,
        _headers = Map.unmodifiable(headers),
        maxRetries = maxRetries < 0 ? 0 : maxRetries {
    inbox = Inbox._(this);
    devices = Devices._(this);
    webhooks = Webhooks._(this);
  }

  final Uri baseUri;
  final DevIdentity? devIdentity;
  final Duration timeout;
  final int maxRetries;
  final String? _token;
  final TokenProvider? _tokenProvider;
  final http.Client _http;
  final bool _ownsHttp;
  final Map<String, String> _headers;

  /// The authenticated user's inbox (needs a user token).
  late final Inbox inbox;

  /// The authenticated user's push devices (needs a user token).
  late final Devices devices;

  /// Tenants' webhook endpoints (needs a service token for the tenant).
  late final Webhooks webhooks;

  static Uri _parseBase(String baseUrl) {
    final uri = Uri.parse(baseUrl.replaceFirst(RegExp(r'/+$'), ''));
    if (!uri.hasScheme || uri.host.isEmpty) {
      throw ArgumentError.value(baseUrl, 'baseUrl', 'not an absolute URL');
    }
    return uri;
  }

  /// Accepts a notification (`202`).
  ///
  /// Durable notifications are retried on connection errors and `5xx`, with
  /// the same idempotency key, so at most one is delivered; ephemeral ones
  /// are never retried. Completing [abortTrigger] cancels the request with
  /// `http.RequestAbortedException`.
  Future<Receipt> publish(PublishRequest request,
      {Future<void>? abortTrigger}) {
    final durable = request.deliveryMode == DeliveryMode.durable;
    final key = request.idempotencyKey ?? (durable ? randomUuid() : null);
    return _call(
      method: 'POST',
      path: '/v1/notifications',
      body: request.toJson(key),
      idempotent: durable,
      abortTrigger: abortTrigger,
      parse: (json) => Receipt.fromJson(json),
    );
  }

  /// What became of a durable notification's external deliveries
  /// (webhooks, email, push); `null` if [tenantId] has no such
  /// notification. Needs a service token for the tenant.
  Future<DeliveryReport?> deliveryReport({
    required String tenantId,
    required String notificationId,
    Future<void>? abortTrigger,
  }) =>
      _call(
        method: 'GET',
        path: '/v1/notifications/${Uri.encodeComponent(notificationId)}'
            '/deliveries',
        query: {'tenant_id': tenantId},
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (json) => DeliveryReport.fromJson(json),
        notFound: () => null,
      );

  /// Streams the authenticated user's notifications over a WebSocket,
  /// reconnecting and resuming after the last cursor until
  /// [Subscription.close].
  ///
  /// [cursor] resumes after a position saved from an earlier subscription.
  /// [onOpen] reports each connection that opens, [onReconnecting] each
  /// reconnect before it happens, and [onClose] the end of the
  /// subscription, with the error when one ended it.
  Subscription subscribe({
    String? cursor,
    void Function(OpenInfo info)? onOpen,
    void Function(ReconnectInfo info)? onReconnecting,
    void Function(NotifyKitException? error)? onClose,
    Duration idleTimeout = const Duration(seconds: 45),
    Duration pingInterval = const Duration(seconds: 15),
    Duration initialDelay = const Duration(seconds: 1),
    Duration maxDelay = const Duration(seconds: 30),
  }) =>
      _startSubscription(
        this,
        SubscriptionOptions(
          cursor: cursor,
          onOpen: onOpen,
          onReconnecting: onReconnecting,
          onClose: onClose,
          idleTimeout: idleTimeout,
          pingInterval: pingInterval,
          initialDelay: initialDelay,
          maxDelay: maxDelay,
        ),
        connector: platform.platformConnect,
        sendsHeaders: platform.platformSendsHeaders,
      );

  /// Closes the HTTP client, if this client created it.
  void close() {
    if (_ownsHttp) _http.close();
  }

  // ------------------------------------------------------------ internals

  /// Whether a rejected token can be replaced by asking again.
  bool get _refreshableToken => _tokenProvider != null;

  /// The bearer token to use now, if any.
  Future<String?> _resolveToken({required bool forceRefresh}) async {
    final provider = _tokenProvider;
    return provider != null
        ? await provider(forceRefresh: forceRefresh)
        : _token;
  }

  /// Credentials as headers.
  Map<String, String> _credentialHeaders(String? token) => {
        ..._headers,
        if (token != null && token.isNotEmpty) 'authorization': 'Bearer $token',
        if (devIdentity case final dev?) ...{
          'x-notifykit-tenant': dev.tenantId,
          'x-notifykit-user': dev.userId,
        },
      };

  Uri _url(String path, [Map<String, String>? query]) => baseUri.replace(
        path: '${baseUri.path}$path',
        queryParameters: query == null || query.isEmpty ? null : query,
      );

  /// One request, retried as the contract says.
  Future<T> _call<T>({
    required String method,
    required String path,
    Map<String, String>? query,
    Object? body,
    required bool idempotent,
    required T Function(Object? json) parse,
    Future<void>? abortTrigger,
    T Function()? notFound,
  }) async {
    var attempt = 0;
    var forceRefresh = false;
    var refreshed = false;
    while (true) {
      final token = await _resolveToken(forceRefresh: forceRefresh);
      NotifyKitException error;
      Duration? retryAfter;
      try {
        final response = await _send(method, _url(path, query),
            token: token, body: body, abortTrigger: abortTrigger);
        if (response.statusCode >= 200 && response.statusCode < 300) {
          final text = utf8.decode(response.bodyBytes);
          return parse(text.isEmpty ? null : jsonDecode(text));
        }
        if (response.statusCode == 404 && notFound != null) {
          return notFound();
        }
        error = ApiException.fromBody(
          response.statusCode,
          utf8.decode(response.bodyBytes, allowMalformed: true),
          reason: response.reasonPhrase,
        );
        retryAfter = parseRetryAfter(response.headers['retry-after']);
      } on ConnectionException catch (err) {
        error = err;
      } on FormatException catch (err) {
        throw NotifyKitException('unreadable answer to $method $path: $err',
            cause: err);
      }
      if (error is ApiException &&
          error.status == 401 &&
          _refreshableToken &&
          !refreshed) {
        refreshed = forceRefresh = true;
        continue;
      }
      final retryable = error is ConnectionException ||
          (error is ApiException && error.retryable);
      if (!idempotent || !retryable || attempt >= maxRetries) throw error;
      final delay = retryAfter ?? backoff(_retryBase, attempt, _retryMax);
      if (abortTrigger == null) {
        await Future<void>.delayed(delay);
      } else {
        var aborted = false;
        await Future.any([
          Future<void>.delayed(delay),
          abortTrigger.then((_) => aborted = true),
        ]);
        if (aborted) throw http.RequestAbortedException(_url(path, query));
      }
      attempt++;
    }
  }

  /// One attempt: the answer, `ConnectionException` without one, or
  /// `http.RequestAbortedException` when the caller aborted.
  Future<http.Response> _send(
    String method,
    Uri url, {
    String? token,
    Object? body,
    Future<void>? abortTrigger,
  }) async {
    var timedOut = false;
    final deadline = Completer<void>();
    final timer = Timer(timeout, () {
      timedOut = true;
      deadline.complete();
    });
    final request = http.AbortableRequest(method, url,
        abortTrigger: abortTrigger == null
            ? deadline.future
            : Future.any([deadline.future, abortTrigger]))
      ..headers.addAll({
        'accept': 'application/json',
        ..._credentialHeaders(token),
        if (body != null) 'content-type': 'application/json',
      });
    if (body != null) request.bodyBytes = utf8.encode(jsonEncode(body));
    try {
      final streamed = await _http.send(request);
      // A client that ignores the abort trigger still can't hang us.
      return await http.Response.fromStream(streamed)
          .timeout(timeout + const Duration(seconds: 1));
    } on http.RequestAbortedException catch (err) {
      if (!timedOut) rethrow;
      throw ConnectionException(
          '$method ${url.path} timed out after ${timeout.inMilliseconds} ms',
          cause: err);
    } on TimeoutException catch (err) {
      throw ConnectionException(
          '$method ${url.path} timed out after ${timeout.inMilliseconds} ms',
          cause: err);
    } on Exception catch (err) {
      if (timedOut) {
        throw ConnectionException(
            '$method ${url.path} timed out after ${timeout.inMilliseconds} ms',
            cause: err);
      }
      throw ConnectionException('$method ${url.path} failed: $err', cause: err);
    } finally {
      timer.cancel();
    }
  }
}

/// The authenticated user's inbox: durable notifications, newest first,
/// with read state.
class Inbox {
  Inbox._(this._client);
  final NotifyKit _client;

  /// One page. [before] is a cursor (a previous page's `nextBefore`);
  /// [limit] is 1–100 (default 20); [unread] lists only unread items.
  Future<InboxPage> list({
    String? before,
    int? limit,
    bool unread = false,
    Future<void>? abortTrigger,
  }) =>
      _client._call(
        method: 'GET',
        path: '/v1/inbox',
        query: {
          if (before != null) 'before': before,
          if (limit != null) 'limit': '$limit',
          if (unread) 'unread': 'true',
        },
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (json) => InboxPage.fromJson(json),
      );

  Future<int> unreadCount({Future<void>? abortTrigger}) => _client._call(
        method: 'GET',
        path: '/v1/inbox/unread-count',
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (json) {
          if (json is Map && json['unread'] is int) {
            return json['unread'] as int;
          }
          throw NotifyKitException('unexpected unread count: $json');
        },
      );

  /// Marks one notification read. Throws [ApiException] 404 if it isn't in
  /// this inbox.
  Future<void> markRead(String id, {Future<void>? abortTrigger}) =>
      _client._call(
        method: 'POST',
        path: '/v1/inbox/${Uri.encodeComponent(id)}/read',
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (_) {},
      );

  /// Marks everything read, or everything up to and including [through].
  /// Returns the cursor it marked through.
  Future<String> markAllRead({String? through, Future<void>? abortTrigger}) =>
      _client._call(
        method: 'POST',
        path: '/v1/inbox/read-all',
        body: {if (through != null) 'through': through},
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (json) {
          if (json is Map && json['read_through'] is String) {
            return json['read_through'] as String;
          }
          throw NotifyKitException('unexpected answer: $json');
        },
      );
}

/// The authenticated user's push devices.
class Devices {
  Devices._(this._client);
  final NotifyKit _client;

  /// Registers a device for push ([platform] `fcm` or `apns`) for this
  /// user, moving it from whoever had it. Call it whenever the platform
  /// hands the app a token; registering again is harmless.
  Future<void> register({
    required String platform,
    required String token,
    Future<void>? abortTrigger,
  }) =>
      _client._call(
        method: 'PUT',
        path: '/v1/devices',
        body: {'platform': platform, 'token': token},
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (_) {},
      );

  /// `false` if this user had no such device.
  Future<bool> unregister({
    required String platform,
    required String token,
    Future<void>? abortTrigger,
  }) =>
      _client._call(
        method: 'DELETE',
        path: '/v1/devices/${Uri.encodeComponent(platform)}'
            '/${Uri.encodeComponent(token)}',
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (_) => true,
        notFound: () => false,
      );

  /// This user's devices, oldest first.
  Future<List<Device>> list({Future<void>? abortTrigger}) => _client._call(
        method: 'GET',
        path: '/v1/devices',
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (json) {
          if (json is Map && json['devices'] is List) {
            return [
              for (final device in json['devices'] as List)
                Device.fromJson(device),
            ];
          }
          throw NotifyKitException('unexpected devices: $json');
        },
      );
}

/// A tenant's own webhook endpoints (`/v1/webhooks`), with the same
/// service token and tenant scope as publishing. The server needs
/// `channels.tenant_webhooks.enabled`.
class Webhooks {
  Webhooks._(this._client);
  final NotifyKit _client;

  String _path(String id) => '/v1/webhooks/${Uri.encodeComponent(id)}';

  /// Registers an endpoint. The result carries its signing `secret`, shown
  /// only now and by [rotateSecret]. Not retried: a repeat would create a
  /// second endpoint.
  Future<WebhookEndpoint> create({
    required String tenantId,
    required String url,
    String description = '',
    List<String> eventTypes = const [],
    bool enabled = true,
    Future<void>? abortTrigger,
  }) =>
      _client._call(
        method: 'POST',
        path: '/v1/webhooks',
        query: {'tenant_id': tenantId},
        body: {
          'url': url,
          'description': description,
          'event_types': eventTypes,
          'enabled': enabled,
        },
        idempotent: false,
        abortTrigger: abortTrigger,
        parse: WebhookEndpoint.fromJson,
      );

  /// The tenant's endpoints, oldest first, without secrets.
  Future<List<WebhookEndpoint>> list({
    required String tenantId,
    Future<void>? abortTrigger,
  }) =>
      _client._call(
        method: 'GET',
        path: '/v1/webhooks',
        query: {'tenant_id': tenantId},
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (json) {
          if (json is Map && json['endpoints'] is List) {
            return [
              for (final endpoint in json['endpoints'] as List)
                WebhookEndpoint.fromJson(endpoint),
            ];
          }
          throw NotifyKitException('unexpected webhook endpoints: $json');
        },
      );

  /// `null` if the tenant has no such endpoint.
  Future<WebhookEndpoint?> get({
    required String tenantId,
    required String id,
    Future<void>? abortTrigger,
  }) =>
      _client._call(
        method: 'GET',
        path: _path(id),
        query: {'tenant_id': tenantId},
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: WebhookEndpoint.fromJson,
        notFound: () => null,
      );

  /// Changes the given fields; the others stay. `null` if the tenant has
  /// no such endpoint.
  Future<WebhookEndpoint?> update({
    required String tenantId,
    required String id,
    String? url,
    String? description,
    List<String>? eventTypes,
    bool? enabled,
    Future<void>? abortTrigger,
  }) =>
      _client._call(
        method: 'PATCH',
        path: _path(id),
        query: {'tenant_id': tenantId},
        body: {
          if (url != null) 'url': url,
          if (description != null) 'description': description,
          if (eventTypes != null) 'event_types': eventTypes,
          if (enabled != null) 'enabled': enabled,
        },
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: WebhookEndpoint.fromJson,
        notFound: () => null,
      );

  /// `false` if the tenant had no such endpoint.
  Future<bool> delete({
    required String tenantId,
    required String id,
    Future<void>? abortTrigger,
  }) =>
      _client._call(
        method: 'DELETE',
        path: _path(id),
        query: {'tenant_id': tenantId},
        idempotent: true,
        abortTrigger: abortTrigger,
        parse: (_) => true,
        notFound: () => false,
      );

  /// A new signing secret, in the result; the old one keeps signing too
  /// for [grace] (the server's default is a day, at most a week). `null`
  /// if the tenant has no such endpoint. Not retried: a repeat would
  /// rotate again.
  Future<WebhookEndpoint?> rotateSecret({
    required String tenantId,
    required String id,
    Duration? grace,
    Future<void>? abortTrigger,
  }) =>
      _client._call(
        method: 'POST',
        path: '${_path(id)}/rotate-secret',
        query: {'tenant_id': tenantId},
        body: {if (grace != null) 'grace_secs': grace.inSeconds},
        idempotent: false,
        abortTrigger: abortTrigger,
        parse: WebhookEndpoint.fromJson,
        notFound: () => null,
      );
}

/// For tests: the same client, streaming through [connector].
Subscription subscribeWith(
  NotifyKit client,
  SubscriptionOptions options, {
  required Connector connector,
  required bool sendsHeaders,
}) =>
    _startSubscription(client, options,
        connector: connector, sendsHeaders: sendsHeaders);
