/// Request semantics against a scripted HTTP server: what is retried, with
/// which idempotency key, and how errors surface.
@TestOn('vm')
library;

import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:http/http.dart' as http;
import 'package:notifykit/notifykit.dart';
import 'package:test/test.dart';

class Seen {
  Seen(this.method, this.uri, this.headers, this.body);
  final String method;
  final Uri uri;
  final HttpHeaders headers;
  final Object? body;

  /// The request target as sent, before any decoding.
  String get requestedPath =>
      uri.hasQuery ? '${uri.path}?${uri.query}' : uri.path;
}

typedef Reply = FutureOr<void> Function(HttpResponse response);

/// Answers requests with [replies] in turn (the last one repeats).
class Scripted {
  Scripted._(this._server, this._replies) {
    _server.listen((request) async {
      final raw = await utf8.decoder.bind(request).join();
      seen.add(Seen(request.method, request.uri, request.headers,
          raw.isEmpty ? null : jsonDecode(raw)));
      final index = seen.length - 1 < _replies.length
          ? seen.length - 1
          : _replies.length - 1;
      await _replies[index](request.response);
    });
  }

  static Future<Scripted> start(List<Reply> replies) async {
    final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    final scripted = Scripted._(server, replies);
    addTearDown(() => server.close(force: true));
    return scripted;
  }

  final HttpServer _server;
  final List<Reply> _replies;
  final seen = <Seen>[];

  String get url => 'http://127.0.0.1:${_server.port}';
}

Reply json(int status, Object? body,
        {Map<String, String> headers = const {}}) =>
    (response) async {
      response.statusCode = status;
      response.headers.contentType = ContentType.json;
      headers.forEach(response.headers.set);
      response.write(jsonEncode(body));
      await response.close();
    };

final accepted = json(202, {'id': 'n1', 'cursor': '7', 'duplicate': false});
final unavailable = json(503, {
  'error': 'unavailable',
  'message': 'temporarily unable to accept notifications',
});

/// Never answers.
Future<void> silent(HttpResponse response) => Completer<void>().future;

final durable = PublishRequest(
  tenantId: 'acme',
  target: const Target.user('alice'),
  eventType: 'ORDER_COMPLETED',
  deliveryMode: DeliveryMode.durable,
  payload: {'orderId': 'SO123'},
);

Future<Object> failure(Future<Object?> future) async {
  try {
    await future;
  } catch (err) {
    return err;
  }
  fail('expected an error');
}

void main() {
  group('publish', () {
    test('durable: retried on 503 with one generated idempotency key',
        () async {
      final server = await Scripted.start([unavailable, unavailable, accepted]);
      final client = NotifyKit(baseUrl: server.url);
      final receipt = await client.publish(durable);

      expect(receipt, const Receipt(id: 'n1', cursor: '7', duplicate: false));
      expect(server.seen, hasLength(3));
      final keys =
          server.seen.map((r) => (r.body as Map)['idempotency_key']).toSet();
      expect(keys, hasLength(1), reason: 'the same key on every attempt');
      expect(keys.single, matches(RegExp(r'^[0-9a-f-]{36}$')));
      expect(server.seen.first.body, {
        'tenant_id': 'acme',
        'target': {'type': 'user', 'id': 'alice'},
        'event_type': 'ORDER_COMPLETED',
        'delivery_mode': 'durable',
        'idempotency_key': keys.single,
        'payload': {'orderId': 'SO123'},
      });
      expect(
          server.seen.first.headers.contentType?.mimeType, 'application/json');
    });

    test("durable: the caller's key is kept; retries stop after maxRetries",
        () async {
      final server = await Scripted.start([unavailable]);
      final client = NotifyKit(baseUrl: server.url, maxRetries: 1);
      final error = await failure(client.publish(PublishRequest(
        tenantId: 'acme',
        target: const Target.user('alice'),
        eventType: 'ORDER_COMPLETED',
        deliveryMode: DeliveryMode.durable,
        idempotencyKey: 'order-SO123',
      )));
      expect(
          error,
          isA<ApiException>()
              .having((e) => e.status, 'status', 503)
              .having((e) => e.code, 'code', 'unavailable'));
      expect(server.seen, hasLength(2));
      for (final request in server.seen) {
        expect((request.body as Map)['idempotency_key'], 'order-SO123');
      }
    });

    test('ephemeral: never retried, no key added', () async {
      final server = await Scripted.start([unavailable, accepted]);
      final client = NotifyKit(baseUrl: server.url);
      final error = await failure(client.publish(const PublishRequest(
        tenantId: 'acme',
        target: Target.broadcast(),
        eventType: 'TYPING',
      )));
      expect(error, isA<ApiException>().having((e) => e.status, 'status', 503));
      expect(server.seen, hasLength(1));
      expect(server.seen.single.body, {
        'tenant_id': 'acme',
        'target': {'type': 'broadcast'},
        'event_type': 'TYPING',
        'delivery_mode': 'ephemeral',
        'payload': null,
      });
    });

    test('a refused notification is not retried', () async {
      final server = await Scripted.start([
        json(422, {
          'error': 'invalid_notification',
          'message': 'event_type is empty'
        }),
      ]);
      final error =
          await failure(NotifyKit(baseUrl: server.url).publish(durable));
      expect(
          error,
          isA<ApiException>()
              .having((e) => e.status, 'status', 422)
              .having((e) => e.code, 'code', 'invalid_notification')
              .having((e) => e.message, 'message', 'event_type is empty')
              .having((e) => e.retryable, 'retryable', false));
      expect(server.seen, hasLength(1));
    });

    test('Retry-After is honoured', () async {
      final server = await Scripted.start([
        json(429, {'error': 'busy', 'message': 'slow down'},
            headers: {'retry-after': '0.3'}),
        accepted,
      ]);
      final watch = Stopwatch()..start();
      await NotifyKit(baseUrl: server.url).publish(durable);
      expect(watch.elapsedMilliseconds, greaterThanOrEqualTo(280));
      expect(server.seen, hasLength(2));
    });

    test("a proxy's HTML error page still becomes an ApiException", () async {
      final server = await Scripted.start([
        (response) async {
          response.statusCode = 502;
          response.headers.contentType = ContentType.html;
          response.write('<html>Bad Gateway</html>');
          await response.close();
        },
      ]);
      final error = await failure(
          NotifyKit(baseUrl: server.url, maxRetries: 0).publish(durable));
      expect(
          error,
          isA<ApiException>()
              .having((e) => e.status, 'status', 502)
              .having((e) => e.code, 'code', 'http_502'));
    });

    test('no answer: ConnectionException, after retries for durable', () async {
      final server = await Scripted.start([silent]);
      final client = NotifyKit(
          baseUrl: server.url,
          timeout: const Duration(milliseconds: 100),
          maxRetries: 1);
      final error = await failure(client.publish(durable));
      expect(
          error,
          isA<ConnectionException>().having(
              (e) => e.message, 'message', contains('timed out after 100 ms')));
      expect(server.seen, hasLength(2));

      final refused = NotifyKit(baseUrl: 'http://127.0.0.1:1', maxRetries: 0);
      expect(
          await failure(refused.publish(durable)), isA<ConnectionException>());
    });

    test("the caller's abort wins and is not retried", () async {
      final server = await Scripted.start([silent]);
      final client = NotifyKit(baseUrl: server.url);
      final error = await failure(client.publish(durable,
          abortTrigger:
              Future<void>.delayed(const Duration(milliseconds: 50))));
      expect(error, isA<http.RequestAbortedException>());
      expect(server.seen, hasLength(1));
    });
  });

  group('credentials', () {
    test('a rejected token is replaced once by asking the provider again',
        () async {
      final server = await Scripted.start([
        json(401, {'error': 'unauthorized', 'message': 'expired'}),
        json(200, {'unread': 3}),
      ]);
      final calls = <bool>[];
      final client = NotifyKit(
        baseUrl: server.url,
        tokenProvider: ({required forceRefresh}) {
          calls.add(forceRefresh);
          return forceRefresh ? 'fresh' : 'stale';
        },
      );
      expect(await client.inbox.unreadCount(), 3);
      expect(calls, [false, true]);
      expect(server.seen.map((r) => r.headers.value('authorization')),
          ['Bearer stale', 'Bearer fresh']);
    });

    test('a static token rejected is final', () async {
      final server = await Scripted.start([
        json(401, {'error': 'unauthorized', 'message': 'expired'}),
      ]);
      final client = NotifyKit(baseUrl: server.url, token: 'static');
      expect(await failure(client.inbox.unreadCount()),
          isA<ApiException>().having((e) => e.status, 'status', 401));
      expect(server.seen, hasLength(1));
    });

    test('dev identity and custom headers', () async {
      final server = await Scripted.start([
        json(200, {'unread': 0})
      ]);
      final client = NotifyKit(
        baseUrl: '${server.url}/',
        devIdentity: const DevIdentity(tenantId: 'acme', userId: 'alice'),
        headers: {'x-request-source': 'tests'},
      );
      await client.inbox.unreadCount();
      final request = server.seen.single;
      expect(request.uri.toString(), '/v1/inbox/unread-count');
      expect(request.headers.value('x-notifykit-tenant'), 'acme');
      expect(request.headers.value('x-notifykit-user'), 'alice');
      expect(request.headers.value('x-request-source'), 'tests');
      expect(request.headers.value('authorization'), isNull);
    });
  });

  group('inbox', () {
    test('query parameters and decoding', () async {
      final server = await Scripted.start([
        json(200, {
          'items': [
            {
              'id': 'n2',
              'cursor': '9',
              'type': 'ORDER_COMPLETED',
              'created_at': '2026-12-01T10:00:00.123456Z',
              'payload': {'orderId': 'SO1'},
              'read': false,
            },
          ],
          'next_before': '9',
        }),
        (response) async {
          response.statusCode = 204;
          await response.close();
        },
        json(200, {'read_through': '9'}),
      ]);
      final client = NotifyKit(baseUrl: server.url);

      final page =
          await client.inbox.list(before: '12', limit: 1, unread: true);
      expect(server.seen[0].uri.toString(),
          '/v1/inbox?before=12&limit=1&unread=true');
      expect(page.nextBefore, '9');
      final item = page.items.single;
      expect(item.id, 'n2');
      expect(item.cursor, '9');
      expect(item.type, 'ORDER_COMPLETED');
      expect(item.createdAt, DateTime.utc(2026, 12, 1, 10, 0, 0, 123, 456));
      expect(item.payload, {'orderId': 'SO1'});
      expect(item.read, isFalse);

      await client.inbox.markRead('a/b c');
      expect(server.seen[1].method, 'POST');
      expect(server.seen[1].uri.path, '/v1/inbox/a%2Fb%20c/read');

      expect(await client.inbox.markAllRead(through: '9'), '9');
      expect(server.seen[2].body, {'through': '9'});
    });
  });

  group('external delivery', () {
    Future<void> noContent(HttpResponse response) async {
      response.statusCode = 204;
      await response.close();
    }

    final notFound =
        json(404, {'error': 'not_found', 'message': 'no such device'});

    test('channels are part of the publish body', () async {
      final server = await Scripted.start([accepted]);
      final client = NotifyKit(baseUrl: server.url);
      await client.publish(PublishRequest(
        tenantId: 'acme',
        target: const Target.user('alice'),
        eventType: 'ORDER_COMPLETED',
        deliveryMode: DeliveryMode.durable,
        idempotencyKey: 'k',
        channels: const Channels(
          push: PushMessage(
              title: 'Order completed',
              body: 'SO123',
              data: {'order_id': 'SO123'}),
          email: EmailMessage(
            to: ['alice@example.com'],
            subject: 'Order completed',
            html: '<p>Done</p>',
            replyTo: 'support@example.com',
          ),
        ),
      ));
      expect((server.seen.single.body as Map)['channels'], {
        'push': {
          'title': 'Order completed',
          'body': 'SO123',
          'data': {'order_id': 'SO123'},
        },
        'email': {
          'to': ['alice@example.com'],
          'subject': 'Order completed',
          'html': '<p>Done</p>',
          'reply_to': 'support@example.com',
        },
      });
      expect(
          const Channels(push: PushMessage(title: 't', body: 'b')).toJson(), {
        'push': {'title': 't', 'body': 'b'},
      });
    });

    test('devices: paths, methods, and a 404 on unregister is false', () async {
      final server = await Scripted.start([
        noContent,
        noContent,
        notFound,
        json(200, {
          'devices': [
            {
              'platform': 'apns',
              'token': 'a1b2',
              'registered_at': '2026-12-01T10:00:00.5Z',
            },
          ],
        }),
      ]);
      final client = NotifyKit(baseUrl: server.url, token: 'user-token');

      await client.devices.register(platform: 'fcm', token: 'tok:en/1');
      expect(server.seen[0].method, 'PUT');
      expect(server.seen[0].uri.path, '/v1/devices');
      expect(server.seen[0].body, {'platform': 'fcm', 'token': 'tok:en/1'});
      expect(
          server.seen[0].headers.value('authorization'), 'Bearer user-token');

      expect(
          await client.devices.unregister(platform: 'fcm', token: 'tok:en/1'),
          isTrue);
      expect(server.seen[1].method, 'DELETE');
      expect(server.seen[1].requestedPath, '/v1/devices/fcm/tok%3Aen%2F1');
      expect(
          await client.devices.unregister(platform: 'fcm', token: 'tok:en/1'),
          isFalse);

      final devices = await client.devices.list();
      expect(server.seen[3].uri.path, '/v1/devices');
      expect(devices.single.platform, 'apns');
      expect(devices.single.token, 'a1b2');
      expect(devices.single.registeredAt,
          DateTime.utc(2026, 12, 1, 10, 0, 0, 500));
    });

    test('delivery report: decoding, and a 404 is null', () async {
      final server = await Scripted.start([
        json(200, {
          'dispatching': false,
          'deliveries': [
            {
              'channel': 'push',
              'destination': 'fcm:…a1b2c3',
              'recipient': 'alice',
              'state': 'pending',
              'attempts': 2,
              'last_error': '503 Service Unavailable',
              'next_attempt_at': '2026-12-01T10:00:05Z',
            },
            {
              'channel': 'webhook',
              'destination': 'billing',
              'state': 'delivered',
              'attempts': 1,
              'delivered_at': '2026-12-01T10:00:01Z',
            },
          ],
        }),
        json(404, {'error': 'not_found', 'message': 'no such notification'}),
        json(403, {'error': 'forbidden_tenant', 'message': 'not yours'}),
      ]);
      final client = NotifyKit(baseUrl: server.url, token: 'service-token');

      final report = (await client.deliveryReport(
          tenantId: 'acme', notificationId: 'n/1'))!;
      expect(server.seen[0].requestedPath,
          '/v1/notifications/n%2F1/deliveries?tenant_id=acme');
      expect(report.dispatching, isFalse);
      final [push, webhook] = report.deliveries;
      expect(push.channel, 'push');
      expect(push.destination, 'fcm:…a1b2c3');
      expect(push.recipient, 'alice');
      expect(push.state, DeliveryState.pending);
      expect(push.attempts, 2);
      expect(push.lastError, '503 Service Unavailable');
      expect(push.nextAttemptAt, DateTime.utc(2026, 12, 1, 10, 0, 5));
      expect(push.deliveredAt, isNull);
      expect(webhook.state, DeliveryState.delivered);
      expect(webhook.recipient, isNull);
      expect(webhook.lastError, isNull);
      expect(webhook.deliveredAt, DateTime.utc(2026, 12, 1, 10, 0, 1));

      expect(await client.deliveryReport(tenantId: 'acme', notificationId: 'x'),
          isNull);
      expect(
          await failure(
              client.deliveryReport(tenantId: 'other', notificationId: 'x')),
          isA<ApiException>()
              .having((e) => e.code, 'code', 'forbidden_tenant'));
    });
  });

  group('webhook endpoints', () {
    Map<String, Object?> endpoint({String? secret, bool enabled = true}) => {
          'id': 'wh_1',
          'url': 'https://hooks.example.com/a',
          'description': 'orders',
          'event_types': ['ORDER_*'],
          'enabled': enabled,
          'created_at': '2026-12-01T10:00:00Z',
          'updated_at': '2026-12-01T10:00:01.5Z',
          if (secret != null) 'secret': secret,
          if (secret == 'whsec_new')
            'previous_secret_expires_at': '2026-12-02T10:00:00Z',
        };
    final notFound = json(
        404, {'error': 'not_found', 'message': 'no such webhook endpoint'});
    Future<void> noContent(HttpResponse response) async {
      response.statusCode = 204;
      await response.close();
    }

    test('bodies, paths, decoding, and 404s', () async {
      final server = await Scripted.start([
        json(201, endpoint(secret: 'whsec_first')),
        json(200, {
          'endpoints': [endpoint()]
        }),
        json(200, endpoint()),
        json(200, endpoint(enabled: false)),
        json(200, endpoint(secret: 'whsec_new')),
        noContent,
        notFound,
        notFound,
        notFound,
        notFound,
      ]);
      final hooks = NotifyKit(baseUrl: server.url, token: 'service').webhooks;

      final created = await hooks.create(
          tenantId: 'acme',
          url: 'https://hooks.example.com/a',
          description: 'orders',
          eventTypes: ['ORDER_*']);
      expect(created.secret, 'whsec_first');
      expect(created.eventTypes, ['ORDER_*']);
      expect(created.updatedAt, DateTime.utc(2026, 12, 1, 10, 0, 1, 500));
      final listed = await hooks.list(tenantId: 'acme');
      expect(listed.single.secret, isNull);
      expect((await hooks.get(tenantId: 'acme', id: 'wh_1'))!.id, 'wh_1');
      final updated =
          await hooks.update(tenantId: 'acme', id: 'wh_1', enabled: false);
      expect(updated!.enabled, isFalse);
      final rotated = await hooks.rotateSecret(
          tenantId: 'acme', id: 'wh_1', grace: const Duration(minutes: 1));
      expect(rotated!.secret, 'whsec_new');
      expect(rotated.previousSecretExpiresAt, DateTime.utc(2026, 12, 2, 10));
      expect(await hooks.delete(tenantId: 'acme', id: 'wh_1'), isTrue);

      expect(await hooks.get(tenantId: 'acme', id: 'a/b c'), isNull);
      expect(await hooks.update(tenantId: 'acme', id: 'x', url: 'https://y'),
          isNull);
      expect(await hooks.delete(tenantId: 'acme', id: 'x'), isFalse);
      expect(await hooks.rotateSecret(tenantId: 'acme', id: 'x'), isNull);

      expect([
        for (final request in server.seen)
          '${request.method} ${request.requestedPath}'
      ], [
        'POST /v1/webhooks?tenant_id=acme',
        'GET /v1/webhooks?tenant_id=acme',
        'GET /v1/webhooks/wh_1?tenant_id=acme',
        'PATCH /v1/webhooks/wh_1?tenant_id=acme',
        'POST /v1/webhooks/wh_1/rotate-secret?tenant_id=acme',
        'DELETE /v1/webhooks/wh_1?tenant_id=acme',
        'GET /v1/webhooks/a%2Fb%20c?tenant_id=acme',
        'PATCH /v1/webhooks/x?tenant_id=acme',
        'DELETE /v1/webhooks/x?tenant_id=acme',
        'POST /v1/webhooks/x/rotate-secret?tenant_id=acme',
      ]);
      expect(server.seen[0].body, {
        'url': 'https://hooks.example.com/a',
        'description': 'orders',
        'event_types': ['ORDER_*'],
        'enabled': true,
      });
      expect(server.seen[3].body, {'enabled': false},
          reason: 'only what changes');
      expect(server.seen[4].body, {'grace_secs': 60});
      expect(server.seen[9].body, <String, Object?>{},
          reason: 'no grace: the server default');
    });

    test('create and rotate are not retried; list is', () async {
      final refused = await Scripted.start([unavailable]);
      final hooks =
          NotifyKit(baseUrl: refused.url, token: 'service', maxRetries: 1)
              .webhooks;
      final created = await failure(
          hooks.create(tenantId: 'acme', url: 'https://hooks.example.com/a'));
      expect(
          created, isA<ApiException>().having((e) => e.status, 'status', 503));
      final rotated =
          await failure(hooks.rotateSecret(tenantId: 'acme', id: 'wh_1'));
      expect(rotated, isA<ApiException>());
      expect(refused.seen, hasLength(2), reason: 'one attempt each');

      final flaky = await Scripted.start([
        unavailable,
        json(200, {
          'endpoints': [endpoint()]
        }),
      ]);
      final client =
          NotifyKit(baseUrl: flaky.url, token: 'service', maxRetries: 1);
      expect(await client.webhooks.list(tenantId: 'acme'), hasLength(1));
      expect(flaky.seen, hasLength(2));
    });
  });
}
