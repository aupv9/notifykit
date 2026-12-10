// Runs in a browser (compiled to JavaScript by test/browser_test.dart):
// the web connector against real servers on another origin. Reports a JSON
// summary to /result on the page's server.
import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;
import 'package:notifykit/notifykit.dart';

/// What happened, for diagnosing a failure.
final _log = <String>[];

Future<void> main() async {
  final params = Uri.base.queryParameters;
  final tenantId = params['tenant']!;
  final userId = params['user']!;
  final result = <String, Object?>{};
  try {
    await _dev(params['dev']!, tenantId, userId, result);
    await _jwt(params['jwt']!, params['jwtDirect']!, tenantId, userId, result);
    result['ok'] = true;
  } catch (error, stack) {
    result['ok'] = false;
    result['error'] = '$error\n$stack';
  }
  result['log'] = _log;
  await http.post(Uri.base.resolve('/result'), body: jsonEncode(result));
}

/// Live delivery, resuming with a saved cursor, and a cursor the server
/// rejects (the browser hides why the handshake failed: the client probes).
Future<void> _dev(String url, String tenantId, String userId,
    Map<String, Object?> result) async {
  final user = NotifyKit(
      baseUrl: url,
      devIdentity: DevIdentity(tenantId: tenantId, userId: userId));
  final publisher = NotifyKit(baseUrl: url);
  Future<Receipt> durable(Object payload) => publisher.publish(PublishRequest(
      tenantId: tenantId,
      target: Target.user(userId),
      eventType: 'BROWSER',
      deliveryMode: DeliveryMode.durable,
      payload: payload));

  final live = _Watch(user);
  await live.opened;
  final receipt = await durable({'text': 'héllo ✓', 'n': 1});
  final first = await live.next();
  await live.subscription.close();
  result['live'] = {
    'idMatches': first.id == receipt.id,
    'cursorMatches': first.cursor == receipt.cursor,
    'payload': first.payload,
  };

  final saved = live.subscription.cursor;
  await durable({'n': 2});
  final resumed = _Watch(user, cursor: saved);
  final info = await resumed.opened;
  final second = await resumed.next();
  await resumed.subscription.close();
  result['resume'] = {
    'resumedFromSaved': info.resumedFrom == saved && saved != null,
    'payload': second.payload,
  };

  final rejected = _Watch(user, cursor: 'not-a-cursor');
  final fresh = await rejected.opened;
  await durable({'n': 3});
  final third = await rejected.next();
  await rejected.subscription.close();
  result['rejectedCursor'] = {
    'reported': rejected.reconnects
        .map((r) => r.error)
        .whereType<ApiException>()
        .map((e) => '${e.status} ${e.code}')
        .toList(),
    'resumedFrom': fresh.resumedFrom,
    'payload': third.payload,
  };
}

/// Tokens valid 3 s: renewed in-band, so a notification published after
/// the first token expired arrives on the same socket (the driver counts
/// the proxy's connections).
Future<void> _jwt(String url, String direct, String tenantId, String userId,
    Map<String, Object?> result) async {
  Future<String> mint(Map<String, Object?> claims) async {
    final response =
        await http.post(Uri.base.resolve('/token'), body: jsonEncode(claims));
    return (jsonDecode(response.body) as Map)['token'] as String;
  }

  final asked = <bool>[];
  final user = NotifyKit(
    baseUrl: url,
    tokenProvider: ({required forceRefresh}) {
      asked.add(forceRefresh);
      return mint({'sub': userId, 'tenant_id': tenantId, 'ttl_secs': 3})
          .then((token) {
        _log.add('token(forceRefresh: $forceRefresh): ${token.length} chars');
        return token;
      });
    },
  );
  // Not through the proxy, which counts the user's connections.
  final service = NotifyKit(
    baseUrl: direct,
    token: await mint({
      'sub': 'svc',
      'tenant_id': tenantId,
      'scope': 'notifykit:publish',
    }),
  );
  final watch = _Watch(user);
  await watch.opened;
  await Future<void>.delayed(const Duration(seconds: 4));
  await service.publish(PublishRequest(
      tenantId: tenantId,
      target: Target.user(userId),
      eventType: 'AFTER_EXPIRY',
      deliveryMode: DeliveryMode.durable));
  final late = await watch.next();
  await watch.subscription.close();
  result['renewal'] = {
    'type': late.type,
    'opens': watch.opens,
    'providerCalls': asked.length,
  };
}

/// Subscribes and collects what the subscription reports.
class _Watch {
  _Watch(NotifyKit client, {String? cursor}) {
    subscription = client.subscribe(
      cursor: cursor,
      onOpen: (info) {
        _log.add('open ${info.position} resumedFrom=${info.resumedFrom}');
        opens++;
        if (!_opened.isCompleted) _opened.complete(info);
      },
      onReconnecting: (info) {
        _log.add(
            'reconnecting #${info.attempt} in ${info.delay}: ${info.error}');
        reconnects.add(info);
      },
    );
    _items = StreamIterator(subscription.notifications);
  }

  late final Subscription subscription;
  late final StreamIterator<NotifyKitNotification> _items;
  final _opened = Completer<OpenInfo>();
  final reconnects = <ReconnectInfo>[];
  int opens = 0;

  Future<OpenInfo> get opened =>
      _opened.future.timeout(const Duration(seconds: 10));

  Future<NotifyKitNotification> next() async {
    if (!await _items.moveNext().timeout(const Duration(seconds: 10))) {
      throw StateError('the subscription ended');
    }
    return _items.current;
  }
}
