/// The shared conformance scenarios (sdks/README.md) against real servers.
/// Run through the harness, which starts them:
///
///     python3 ../harness/run.py -- dart test
///
/// Stream scenarios run twice: through `dart:io` (what `subscribe` uses
/// outside browsers) and through `web_socket_channel` with credentials in
/// the query (what it uses in browsers).
@TestOn('vm')
library;

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:http/http.dart' as http;
import 'package:notifykit/notifykit.dart';
import 'package:test/test.dart';

import 'support/recorder.dart';

final _env = Platform.environment;
final devUrl = _env['NOTIFYKIT_TEST_URL'] ?? '';
final jwtUrl = _env['NOTIFYKIT_TEST_JWT_URL'] ?? '';
final control = _env['NOTIFYKIT_TEST_CONTROL'] ?? '';
final skip = devUrl.isEmpty
    ? 'needs the harness: python3 ../harness/run.py -- dart test'
    : null;

// ------------------------------------------------------------------ helpers

Future<Object?> controlCall(String method, String path, [Object? body]) async {
  final request = http.Request(method, Uri.parse('$control$path'));
  if (body != null) request.body = jsonEncode(body);
  final response = await http.Response.fromStream(await request.send());
  if (response.statusCode >= 300) {
    fail('control $method $path: ${response.statusCode} ${response.body}');
  }
  return response.body.isEmpty ? null : jsonDecode(response.body);
}

Future<String> mint(Map<String, Object?> claims) async =>
    ((await controlCall('POST', '/token', claims)) as Map)['token'] as String;

Future<String> serviceToken(String tenantId) => mint({
      'sub': 'billing-service',
      'tenant_id': tenantId,
      'scope': 'notifykit:publish',
    });

class Proxy {
  Proxy(this.id, this.url);
  final String id;
  final String url;

  static Future<Proxy> start([String upstream = 'dev']) async {
    final created =
        (await controlCall('POST', '/proxies', {'upstream': upstream})) as Map;
    final proxy = Proxy(created['id'] as String, created['url'] as String);
    addTearDown(() => controlCall('DELETE', '/proxies/${proxy.id}'));
    return proxy;
  }

  Future<void> cut() => controlCall('POST', '/proxies/$id/cut');
  Future<void> freeze() => controlCall('POST', '/proxies/$id/freeze');
  Future<int> total() async =>
      ((await controlCall('GET', '/proxies/$id')) as Map)['total'] as int;
}

final _random = Random();

/// A fresh tenant and user per test, so tests can't see each other's
/// notifications.
({String tenantId, String userId}) identity() {
  final suffix = _random.nextInt(1 << 32).toRadixString(36);
  return (tenantId: 't-$suffix', userId: 'u-$suffix');
}

NotifyKit publisher() {
  final client = NotifyKit(baseUrl: devUrl);
  addTearDown(client.close);
  return client;
}

NotifyKit userClient(String url, String tenantId, String userId) {
  final client = NotifyKit(
      baseUrl: url,
      devIdentity: DevIdentity(tenantId: tenantId, userId: userId));
  addTearDown(client.close);
  return client;
}

PublishRequest durable(String tenantId, String userId, Object? payload,
        {String? idempotencyKey}) =>
    PublishRequest(
      tenantId: tenantId,
      target: Target.user(userId),
      eventType: 'ORDER_COMPLETED',
      deliveryMode: DeliveryMode.durable,
      idempotencyKey: idempotencyKey,
      payload: payload,
    );

Future<Object> failure(Future<Object?> future) async {
  try {
    await future;
  } catch (err) {
    return err;
  }
  fail('expected an error');
}

Future<void> pause(int ms) => Future<void>.delayed(Duration(milliseconds: ms));

// ---------------------------------------------------------------- scenarios

void main() {
  group('publish', skip: skip, () {
    test('C1 durable publish returns a receipt; the same key is a duplicate',
        () async {
      final (:tenantId, :userId) = identity();
      final first = await publisher().publish(
          durable(tenantId, userId, {'n': 1}, idempotencyKey: 'order-1'));
      expect(first.id, isNotEmpty);
      expect(first.cursor, isNotEmpty);
      expect(first.duplicate, isFalse);

      final again = await publisher().publish(
          durable(tenantId, userId, {'n': 2}, idempotencyKey: 'order-1'));
      expect(
          again, Receipt(id: first.id, cursor: first.cursor, duplicate: true));
    });

    test('C2 ephemeral publish has no cursor', () async {
      final (:tenantId, userId: _) = identity();
      final receipt = await publisher().publish(PublishRequest(
          tenantId: tenantId,
          target: const Target.broadcast(),
          eventType: 'TYPING'));
      expect(receipt.id, isNotEmpty);
      expect(receipt.cursor, isNull);
      expect(receipt.duplicate, isFalse);
    });

    test('C3 an invalid notification is an ApiException 422', () async {
      final (:tenantId, :userId) = identity();
      final error = await failure(publisher().publish(PublishRequest(
          tenantId: tenantId, target: Target.user(userId), eventType: '')));
      expect(
          error,
          isA<ApiException>()
              .having((e) => e.status, 'status', 422)
              .having((e) => e.code, 'code', 'invalid_notification'));
    });
  });

  for (final transport in [Transport.native, Transport.channel]) {
    group('stream (${transport.name})', skip: skip, () {
      test('C4 live notifications arrive in order, payloads intact', () async {
        final (:tenantId, :userId) = identity();
        final recorder =
            Recorder.start(transport, userClient(devUrl, tenantId, userId));
        await recorder.opened();

        final payload = {
          'text': 'héllo "quoted" ✓ 🎉\n',
          'n': 12345678901,
          'f': 1.5,
          'nested': {
            'list': [1, null, true],
          },
        };
        final receipt =
            await publisher().publish(durable(tenantId, userId, payload));
        await publisher().publish(PublishRequest(
          tenantId: tenantId,
          target: Target.users([userId, 'someone-else']),
          eventType: 'TYPING',
          payload: {'typing': true},
        ));
        await recorder.received(2);

        final [first, second] = recorder.notifications;
        expect(first.id, receipt.id);
        expect(first.cursor, receipt.cursor);
        expect(first.type, 'ORDER_COMPLETED');
        expect(first.payload, payload);
        expect(first.createdAt.difference(DateTime.now()).abs(),
            lessThan(const Duration(minutes: 1)));
        expect(second.type, 'TYPING');
        expect(second.cursor, isNull, reason: 'ephemeral: no cursor');
        expect(recorder.subscription.cursor, receipt.cursor,
            reason: "ephemeral notifications don't move the cursor");
      });

      test('C5 a new subscription resumes after a saved cursor', () async {
        final (:tenantId, :userId) = identity();
        final client = userClient(devUrl, tenantId, userId);

        // Saved before any notification: the stream's starting position.
        final first = Recorder.start(transport, client);
        await first.opened();
        final position = first.subscription.cursor;
        expect(position, isNotNull);
        expect(first.opens.single.position, position);
        await first.subscription.close();

        await publisher().publish(durable(tenantId, userId, {'n': 1}));
        final second = Recorder.start(transport, client, cursor: position);
        await second.received(1);
        expect(second.opens.first.resumedFrom, position);
        expect(second.payloads, [
          {'n': 1},
        ]);
        final saved = second.subscription.cursor;
        await second.subscription.close();

        await publisher().publish(durable(tenantId, userId, {'n': 2}));
        await publisher().publish(durable(tenantId, userId, {'n': 3}));
        final third = Recorder.start(transport, client, cursor: saved);
        await third.received(2);
        await pause(300);
        expect(
            third.payloads,
            [
              {'n': 2},
              {'n': 3},
            ],
            reason: 'exactly what was missed');
      });

      test('C6 after the connection drops, it reconnects and replays',
          () async {
        final (:tenantId, :userId) = identity();
        final link = await Proxy.start();
        final recorder =
            Recorder.start(transport, userClient(link.url, tenantId, userId));
        await recorder.opened();
        await publisher().publish(durable(tenantId, userId, {'n': 1}));
        await recorder.received(1);

        await link.cut();
        await publisher().publish(durable(tenantId, userId, {'n': 2}));
        await recorder.opened(2);
        await publisher().publish(durable(tenantId, userId, {'n': 3}));
        await recorder.received(3);
        await pause(300);

        expect(recorder.payloads, [
          {'n': 1},
          {'n': 2},
          {'n': 3},
        ]);
        expect(recorder.reconnects, isNotEmpty);
        expect(recorder.reconnects.first.error, isA<ConnectionException>());
        expect(recorder.opens[1].resumedFrom, recorder.notifications[0].cursor);
        expect(await link.total(), greaterThanOrEqualTo(2));
      });

      test('C7 a silent connection is detected by the idle timeout', () async {
        final (:tenantId, :userId) = identity();
        final link = await Proxy.start();
        final recorder = Recorder.start(
          transport,
          userClient(link.url, tenantId, userId),
          idleTimeout: const Duration(milliseconds: 2500),
          pingInterval: const Duration(milliseconds: 300),
        );
        await recorder.opened();
        // Quiet but alive: the pings' answers keep it open.
        await pause(3000);
        expect(recorder.opens, hasLength(1));

        await link.freeze();
        await publisher().publish(durable(tenantId, userId, {'n': 1}));
        await recorder.received(1);

        expect(recorder.opens, hasLength(2));
        expect(recorder.reconnects.first.error.message,
            contains('no data for 2500 ms'));
      });

      test('C8 a cursor the server rejects: restart from now, reported',
          () async {
        final (:tenantId, :userId) = identity();
        final recorder = Recorder.start(
            transport, userClient(devUrl, tenantId, userId),
            cursor: 'not-a-cursor');
        await recorder.opened();

        expect(
            recorder.reconnects.first.error,
            isA<ApiException>()
                .having((e) => e.status, 'status', 400)
                .having((e) => e.code, 'code', 'invalid_last_event_id'));
        expect(recorder.opens.first.resumedFrom, isNull);

        await publisher().publish(durable(tenantId, userId, {'n': 1}));
        await recorder.received(1);
      });

      test('C9 close() stops delivery and reports once, without an error',
          () async {
        final (:tenantId, :userId) = identity();
        final recorder =
            Recorder.start(transport, userClient(devUrl, tenantId, userId));
        await recorder.opened();
        await recorder.subscription.close();
        await recorder.subscription.close();
        await publisher().publish(durable(tenantId, userId, {'n': 1}));
        await pause(300);
        expect(recorder.notifications, isEmpty);
        expect(recorder.closes, [null]);
        expect(recorder.streamErrors, isEmpty);
        expect(recorder.streamDone, isTrue);
        expect(recorder.subscription.isClosed, isTrue);
      });

      test('C12 streams and inboxes with a user token', () async {
        final (:tenantId, :userId) = identity();
        final user = NotifyKit(
          baseUrl: jwtUrl,
          tokenProvider: ({required forceRefresh}) =>
              mint({'sub': userId, 'tenant_id': tenantId}),
        );
        final recorder = Recorder.start(transport, user);
        await recorder.opened();
        final sender =
            NotifyKit(baseUrl: jwtUrl, token: await serviceToken(tenantId));
        await sender.publish(durable(tenantId, userId, {'n': 1}));
        await recorder.received(1);
        expect((await user.inbox.list()).items, hasLength(1));
      });

      test(
          'C13 an expired token is replaced on reconnect, without gaps '
          '(in-band renewal failed)', () async {
        final (:tenantId, :userId) = identity();
        final calls = <bool>[];
        // The first token lives 2 s. Renewing it fails (the provider is
        // briefly down), so the server closes with 4001 at expiry and the
        // subscription reconnects asking for a fresh token.
        final user = NotifyKit(
          baseUrl: jwtUrl,
          tokenProvider: ({required forceRefresh}) {
            calls.add(forceRefresh);
            if (calls.length > 1 && !forceRefresh) {
              throw StateError('identity provider briefly unavailable');
            }
            return mint({'sub': userId, 'tenant_id': tenantId, 'ttl_secs': 2});
          },
        );
        final recorder = Recorder.start(transport, user);
        await recorder.opened();
        final sender =
            NotifyKit(baseUrl: jwtUrl, token: await serviceToken(tenantId));
        await sender.publish(durable(tenantId, userId, {'n': 1}));
        await recorder.received(1);

        await recorder.opened(2);
        await sender.publish(durable(tenantId, userId, {'n': 2}));
        await recorder.received(2);
        await pause(300);

        expect(recorder.payloads, [
          {'n': 1},
          {'n': 2},
        ]);
        expect(recorder.opens[1].resumedFrom, recorder.notifications[0].cursor);
        expect(calls.first, isFalse);
        expect(calls.last, isTrue, reason: 'reconnected with forceRefresh');
        expect(recorder.reconnects.first.error.message, contains('expired'));
        expect(recorder.reconnects.first.delay, Duration.zero);
      });

      test('C14 a token the server keeps rejecting ends the subscription',
          () async {
        final calls = <bool>[];
        final recorder = Recorder.start(
          transport,
          NotifyKit(
            baseUrl: jwtUrl,
            tokenProvider: ({required forceRefresh}) {
              calls.add(forceRefresh);
              return 'not-a-jwt';
            },
          ),
        );
        await recorder.until('close', (r) => r.closes.isNotEmpty);
        expect(recorder.closes.single,
            isA<ApiException>().having((e) => e.status, 'status', 401));
        expect(calls, [false, true], reason: 'asked for a fresh token once');
        expect(recorder.opens, isEmpty);
        await recorder.until('the stream to end', (r) => r.streamDone);
        expect(recorder.streamErrors, [recorder.closes.single]);
      });

      test(
          'C16 renewal happens in-band: the same connection outlives the token',
          () async {
        final (:tenantId, :userId) = identity();
        final link = await Proxy.start('jwt');
        var calls = 0;
        final user = NotifyKit(
          baseUrl: link.url,
          tokenProvider: ({required forceRefresh}) {
            calls++;
            return mint({'sub': userId, 'tenant_id': tenantId, 'ttl_secs': 3});
          },
        );
        final firstToken = DateTime.now();
        final recorder = Recorder.start(transport, user);
        await recorder.opened();
        final sender =
            NotifyKit(baseUrl: jwtUrl, token: await serviceToken(tenantId));
        await sender.publish(durable(tenantId, userId, {'n': 1}));
        await recorder.received(1);

        // Past the first token's expiry (at most 3 s after it was minted).
        final expired = firstToken.add(const Duration(milliseconds: 3600));
        await Future<void>.delayed(expired.difference(DateTime.now()));
        await sender.publish(durable(tenantId, userId, {'n': 2}));
        await recorder.received(2);
        await pause(300);

        expect(recorder.payloads, [
          {'n': 1},
          {'n': 2},
        ]);
        expect(recorder.opens, hasLength(1));
        expect(recorder.reconnects, isEmpty);
        expect(await link.total(), 1, reason: 'one connection throughout');
        expect(calls, greaterThanOrEqualTo(2));
      });
    });
  }

  group('inbox', skip: skip, () {
    test('C10 pages, unread count, mark read, mark all read', () async {
      final (:tenantId, :userId) = identity();
      final client = userClient(devUrl, tenantId, userId);
      final receipts = [
        for (final n in [1, 2, 3])
          await publisher().publish(durable(tenantId, userId, {'n': n})),
      ];
      await publisher().publish(PublishRequest(
          tenantId: tenantId,
          target: Target.user(userId),
          eventType: 'TYPING')); // not stored

      final page = await client.inbox.list(limit: 2);
      expect([
        for (final i in page.items) [i.id, i.payload, i.read],
      ], [
        [
          receipts[2].id,
          {'n': 3},
          false
        ],
        [
          receipts[1].id,
          {'n': 2},
          false
        ],
      ]);
      expect(page.nextBefore, isNotNull);
      final last = await client.inbox.list(limit: 2, before: page.nextBefore);
      expect([for (final i in last.items) i.id], [receipts[0].id]);
      expect(last.nextBefore, isNull);
      expect(await client.inbox.unreadCount(), 3);

      await client.inbox.markRead(receipts[0].id);
      await client.inbox.markRead(receipts[0].id); // idempotent
      expect(await client.inbox.unreadCount(), 2);
      final unread = await client.inbox.list(unread: true);
      expect([for (final i in unread.items) i.id],
          [receipts[2].id, receipts[1].id]);

      final missing = await failure(
          client.inbox.markRead('01900000-0000-7000-8000-000000000000'));
      expect(
          missing,
          isA<ApiException>()
              .having((e) => e.status, 'status', 404)
              .having((e) => e.code, 'code', 'not_found'));

      expect(await client.inbox.markAllRead(through: receipts[1].cursor),
          receipts[1].cursor);
      expect(await client.inbox.unreadCount(), 1);
      // Without `through`: the store's head, which a memory store shares
      // between tenants, so only check that one comes back.
      expect(await client.inbox.markAllRead(), isNotEmpty);
      expect(await client.inbox.unreadCount(), 0);
    });
  });

  group('external delivery', skip: skip, () {
    test('C17 a subscribed webhook receives durable notifications, signed',
        () async {
      final (:tenantId, :userId) = identity();
      final sent = await publisher().publish(PublishRequest(
        tenantId: tenantId,
        target: Target.user(userId),
        eventType: 'WEBHOOK_TEST',
        deliveryMode: DeliveryMode.durable,
        payload: {'n': 1, 'text': 'héllo ✓'},
      ));
      final deadline = DateTime.now().add(const Duration(seconds: 10));
      late DeliveryReport report;
      while (true) {
        report = (await publisher()
            .deliveryReport(tenantId: tenantId, notificationId: sent.id))!;
        if (!report.dispatching &&
            report.deliveries.isNotEmpty &&
            report.deliveries.every((d) => d.state != DeliveryState.pending)) {
          break;
        }
        if (DateTime.now().isAfter(deadline)) fail('never delivered: $report');
        await pause(50);
      }
      final delivery = report.deliveries.single;
      expect(delivery.channel, 'webhook');
      expect(delivery.destination, 'sdk-tests');
      expect(delivery.state, DeliveryState.delivered);
      expect(delivery.attempts, 1);
      expect(delivery.deliveredAt, isNotNull);
      expect(delivery.nextAttemptAt, isNull);

      final hooks = (await controlCall('GET', '/hooks?id=${sent.id}')) as List;
      expect(hooks, hasLength(1));
      final hook = hooks.single as Map;
      expect(hook['signature_valid'], isTrue);
      expect(hook['attempt'], 1);
      expect((hook['body'] as Map)['payload'], {'n': 1, 'text': 'héllo ✓'});

      final unsubscribed =
          await publisher().publish(durable(tenantId, userId, {'n': 2}));
      final none = (await publisher().deliveryReport(
          tenantId: tenantId, notificationId: unsubscribed.id))!;
      expect(none.dispatching, isFalse);
      expect(none.deliveries, isEmpty);
    });

    test('C18 devices: register, list, unregister', () async {
      final (:tenantId, :userId) = identity();
      final client = userClient(devUrl, tenantId, userId);
      await client.devices.register(platform: 'fcm', token: 'fcm:$userId');
      await client.devices.register(platform: 'apns', token: 'apns-$userId');
      var devices = await client.devices.list();
      expect([for (final d in devices) '${d.platform} ${d.token}'],
          ['fcm fcm:$userId', 'apns apns-$userId']);
      expect(devices.first.registeredAt.isUtc, isTrue);

      await client.devices.register(platform: 'apns', token: 'apns-$userId');
      expect(await client.devices.list(), hasLength(2),
          reason: 'registering again is harmless');

      expect(
          await client.devices
              .unregister(platform: 'fcm', token: 'fcm:$userId'),
          isTrue);
      expect(
          await client.devices
              .unregister(platform: 'fcm', token: 'fcm:$userId'),
          isFalse);
      devices = await client.devices.list();
      expect([for (final d in devices) d.token], ['apns-$userId']);

      expect(
          await failure(client.devices.register(platform: 'sms', token: 'x')),
          isA<ApiException>()
              .having((e) => e.status, 'status', 422)
              .having((e) => e.code, 'code', 'invalid_device'));
    });

    test('C19 channels need a durable notification and a configured channel',
        () async {
      final (:tenantId, :userId) = identity();
      const push = Channels(push: PushMessage(title: 'Hi', body: 'There'));
      final ephemeral = await failure(publisher().publish(PublishRequest(
        tenantId: tenantId,
        target: Target.user(userId),
        eventType: 'ORDER_COMPLETED',
        channels: push,
      )));
      expect(
          ephemeral,
          isA<ApiException>()
              .having((e) => e.status, 'status', 422)
              .having((e) => e.code, 'code', 'invalid_notification'));

      final unavailable = await failure(publisher().publish(PublishRequest(
        tenantId: tenantId,
        target: Target.user(userId),
        eventType: 'ORDER_COMPLETED',
        deliveryMode: DeliveryMode.durable,
        channels: push,
      )));
      expect(
          unavailable,
          isA<ApiException>()
              .having((e) => e.status, 'status', 422)
              .having((e) => e.code, 'code', 'channel_unavailable'));
    });

    test('C20 delivery reports: unknown is null, other tenants are refused',
        () async {
      final (:tenantId, :userId) = identity();
      expect(
          await publisher().deliveryReport(
              tenantId: tenantId,
              notificationId: '01900000-0000-7000-8000-000000000000'),
          isNull);

      final service =
          NotifyKit(baseUrl: jwtUrl, token: await serviceToken(tenantId));
      addTearDown(service.close);
      final sent = await service.publish(durable(tenantId, userId, {'n': 1}));
      expect(
          await service.deliveryReport(
              tenantId: tenantId, notificationId: sent.id),
          isA<DeliveryReport>());
      expect(
          await failure(service.deliveryReport(
              tenantId: '$tenantId-other', notificationId: sent.id)),
          isA<ApiException>()
              .having((e) => e.status, 'status', 403)
              .having((e) => e.code, 'code', 'forbidden_tenant'));
    });

    test('C21 tenant webhook endpoints: create, signed delivery, management',
        () async {
      final (:tenantId, :userId) = identity();
      final path = 'tenant-${_random.nextInt(1 << 32).toRadixString(36)}';
      final client = publisher();
      final hooks = client.webhooks;
      final created = await hooks.create(
        tenantId: tenantId,
        url: '$control/hooks/$path',
        description: 'conformance',
        eventTypes: ['WEBHOOK_*'],
      );
      expect(created.id, startsWith('wh_'));
      expect(created.secret, startsWith('whsec_'));
      await controlCall(
          'PUT', '/hook-secrets/$path', {'secret': created.secret});

      final sent = await client.publish(PublishRequest(
        tenantId: tenantId,
        target: Target.user(userId),
        eventType: 'WEBHOOK_TENANT',
        deliveryMode: DeliveryMode.durable,
        payload: {'n': 1},
      ));
      final deadline = DateTime.now().add(const Duration(seconds: 10));
      while (true) {
        final report = (await client.deliveryReport(
            tenantId: tenantId, notificationId: sent.id))!;
        final mine =
            report.deliveries.where((d) => d.destination == created.id);
        if (mine.isNotEmpty && mine.single.state == DeliveryState.delivered) {
          expect(mine.single.attempts, 1);
          break;
        }
        if (DateTime.now().isAfter(deadline)) fail('never delivered: $report');
        await pause(50);
      }
      final received = [
        for (final hook
            in (await controlCall('GET', '/hooks?id=${sent.id}')) as List)
          if ((hook as Map)['path'] == path) hook,
      ];
      expect(received, hasLength(1));
      expect(received.single['signature_valid'], isTrue);
      expect((received.single['body'] as Map)['payload'], {'n': 1});

      final listed = await hooks.list(tenantId: tenantId);
      expect(listed.map((e) => e.id), [created.id]);
      expect(listed.single.secret, isNull, reason: 'never listed');
      expect((await hooks.get(tenantId: tenantId, id: created.id))!.url,
          '$control/hooks/$path');
      final disabled = await hooks.update(
          tenantId: tenantId, id: created.id, enabled: false);
      expect(disabled!.enabled, isFalse);
      expect(disabled.eventTypes, ['WEBHOOK_*'], reason: 'the rest stays');
      final rotated =
          await hooks.rotateSecret(tenantId: tenantId, id: created.id);
      expect(rotated!.secret, startsWith('whsec_'));
      expect(rotated.secret, isNot(created.secret));
      expect(await hooks.delete(tenantId: tenantId, id: created.id), isTrue);
      expect(await hooks.delete(tenantId: tenantId, id: created.id), isFalse);
      expect(await hooks.get(tenantId: tenantId, id: created.id), isNull);
    });

    test('C22 webhook endpoints: refused URLs and other tenants', () async {
      final (:tenantId, userId: _) = identity();
      expect(
          await failure(publisher()
              .webhooks
              .create(tenantId: tenantId, url: 'ftp://hooks.example.com/x')),
          isA<ApiException>()
              .having((e) => e.status, 'status', 422)
              .having((e) => e.code, 'code', 'invalid_endpoint'));
      final service =
          NotifyKit(baseUrl: jwtUrl, token: await serviceToken(tenantId));
      addTearDown(service.close);
      expect(
          await failure(service.webhooks.create(
              tenantId: '$tenantId-other', url: 'https://hooks.example.com/x')),
          isA<ApiException>()
              .having((e) => e.status, 'status', 403)
              .having((e) => e.code, 'code', 'forbidden_tenant'));
    });
  });

  group('jwt', skip: skip, () {
    test('C11 publishing needs a service token for the tenant', () async {
      final (:tenantId, :userId) = identity();
      final client =
          NotifyKit(baseUrl: jwtUrl, token: await serviceToken(tenantId));
      expect(
          (await client.publish(durable(tenantId, userId, {'n': 1}))).duplicate,
          isFalse);

      final other =
          await failure(client.publish(durable('$tenantId-other', userId, {})));
      expect(
          other,
          isA<ApiException>()
              .having((e) => e.status, 'status', 403)
              .having((e) => e.code, 'code', 'forbidden_tenant'));

      final anonymous = await failure(
          NotifyKit(baseUrl: jwtUrl).publish(durable(tenantId, userId, {})));
      expect(
          anonymous,
          isA<ApiException>()
              .having((e) => e.status, 'status', 401)
              .having((e) => e.code, 'code', 'unauthorized'));
    });

    test('C15 a request with a rejected token is retried once with a fresh one',
        () async {
      final (:tenantId, :userId) = identity();
      final calls = <bool>[];
      final client = NotifyKit(
        baseUrl: jwtUrl,
        tokenProvider: ({required forceRefresh}) async {
          calls.add(forceRefresh);
          return forceRefresh
              ? mint({'sub': userId, 'tenant_id': tenantId})
              : 'stale';
        },
      );
      expect(await client.inbox.unreadCount(), 0);
      expect(calls, [false, true]);
    });
  });
}
