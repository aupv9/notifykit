/// The socket state machine against a scripted WebSocket server: pings,
/// close codes, refused handshakes, renewal.
@TestOn('vm')
library;

import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:notifykit/notifykit.dart';
import 'package:test/test.dart';

import 'support/recorder.dart';

/// One connection's view for a script.
class Peer {
  Peer(this.socket, this.request) {
    socket.listen((message) {
      if (message is String) {
        final frame = jsonDecode(message) as Map<String, Object?>;
        received.add(frame);
        onFrame?.call(frame);
      }
      _changes.add(null);
    }, onDone: () => _changes.add(null));
  }

  /// Called with each client frame.
  void Function(Map<String, Object?> frame)? onFrame;

  final WebSocket socket;
  final HttpRequest request;
  final received = <Map<String, Object?>>[];
  final _changes = StreamController<void>.broadcast(sync: true);

  void send(Object frame) => socket.add(jsonEncode(frame));

  void hello(String position) => send({'op': 'hello', 'position': position});

  void notify(String id, {String? cursor, Object? payload}) => send({
        'op': 'notification',
        'data': {
          'id': id,
          if (cursor != null) 'cursor': cursor,
          'type': 'T',
          'created_at': '2026-01-01T00:00:00Z',
          'payload': payload,
        },
      });

  /// Waits for a client frame with [op].
  Future<Map<String, Object?>> next(String op,
      {Duration timeout = const Duration(seconds: 5)}) async {
    Map<String, Object?>? found() =>
        received.where((f) => f['op'] == op).firstOrNull;
    if (found() case final frame?) return frame;
    final reached = Completer<Map<String, Object?>>();
    final listening = _changes.stream.listen((_) {
      if (found() case final frame? when !reached.isCompleted) {
        reached.complete(frame);
      }
    });
    try {
      return await reached.future.timeout(timeout);
    } finally {
      await listening.cancel();
    }
  }
}

typedef Script = FutureOr<void> Function(int index, HttpRequest request);

/// Runs [script] for each request (the index counts from 0).
Future<String> scriptedServer(Script script) async {
  final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
  addTearDown(() => server.close(force: true));
  var index = 0;
  server.listen((request) => script(index++, request));
  return 'http://127.0.0.1:${server.port}';
}

Future<Peer> upgrade(HttpRequest request) async =>
    Peer(await WebSocketTransformer.upgrade(request), request);

Future<void> refuse(HttpRequest request, int status, String code) async {
  request.response
    ..statusCode = status
    ..headers.contentType = ContentType.json
    ..write(jsonEncode({'error': code, 'message': 'scripted $code'}));
  await request.response.close();
}

/// An unsigned token: the client only reads `exp`.
String token(DateTime expires, {String sub = 'alice'}) {
  String part(Object json) =>
      base64Url.encode(utf8.encode(jsonEncode(json))).replaceAll('=', '');
  final exp = expires.millisecondsSinceEpoch / 1000;
  return '${part({'alg': 'none'})}.${part({'sub': sub, 'exp': exp})}.x';
}

NotifyKit client(String url, {TokenProvider? tokenProvider}) =>
    tokenProvider == null
        ? NotifyKit(
            baseUrl: url,
            devIdentity: const DevIdentity(tenantId: 'acme', userId: 'alice'))
        : NotifyKit(baseUrl: url, tokenProvider: tokenProvider);

void main() {
  test('pings at the interval; the answers keep a quiet socket open', () async {
    final peers = <Peer>[];
    final url = await scriptedServer((i, request) async {
      final peer = await upgrade(request);
      peers.add(peer);
      peer.onFrame = (frame) {
        if (frame['op'] == 'ping') peer.send({'op': 'pong'});
      };
      peer.hello('1');
    });
    final recorder = Recorder.start(
      Transport.native,
      client(url),
      pingInterval: const Duration(milliseconds: 100),
      idleTimeout: const Duration(milliseconds: 1000),
    );
    await recorder.opened();
    await Future<void>.delayed(const Duration(milliseconds: 1500));
    expect(peers, hasLength(1));
    expect(peers.single.received.where((f) => f['op'] == 'ping').length,
        greaterThanOrEqualTo(10));
    expect(recorder.reconnects, isEmpty);
    // Dev identity travels as headers outside browsers, not in the URL.
    expect(peers.single.request.headers.value('x-notifykit-user'), 'alice');
    expect(peers.single.request.uri.queryParameters, isEmpty);
  });

  for (final (code, label) in [
    (4002, 'closed by the server'),
    (1011, 'replay failed'),
    (null, 'dropped without a close frame'),
  ]) {
    test('$label: reconnect after a backoff, resuming after the last cursor',
        () async {
      final requests = <HttpRequest>[];
      final url = await scriptedServer((i, request) async {
        requests.add(request);
        final peer = await upgrade(request);
        if (i == 0) {
          peer.hello('10');
          peer.notify('a', cursor: '11');
          peer.notify('b'); // ephemeral: doesn't move the cursor
          await Future<void>.delayed(const Duration(milliseconds: 50));
          if (code == null) {
            await peer.socket.close(); // closed without a status code
          } else {
            await peer.socket.close(code, 'scripted');
          }
        } else {
          peer.hello('11');
        }
      });
      final recorder = Recorder.start(Transport.native, client(url),
          initialDelay: const Duration(milliseconds: 100));
      await recorder.opened(2);

      expect(requests[1].uri.queryParameters['last_event_id'], '11');
      expect(recorder.opens[1].resumedFrom, '11');
      final reconnect = recorder.reconnects.single;
      expect(reconnect.error, isA<ConnectionException>());
      if (code != null) expect(reconnect.error.message, contains('$code'));
      expect(reconnect.delay.inMilliseconds, inInclusiveRange(50, 100));
      expect(recorder.payloads, [null, null]);
    });
  }

  test('unknown ops and binary frames are ignored', () async {
    final url = await scriptedServer((i, request) async {
      final peer = await upgrade(request);
      peer.hello('1');
      peer.send({'op': 'from_the_future', 'x': 1});
      peer.socket.add([1, 2, 3]);
      peer.notify('a', cursor: '2', payload: {'n': 1});
    });
    final recorder = Recorder.start(Transport.native, client(url));
    await recorder.received(1);
    expect(recorder.payloads, [
      {'n': 1},
    ]);
    expect(recorder.reconnects, isEmpty);
    expect(recorder.subscription.cursor, '2');
  });

  test("a callback that throws doesn't stop the stream", () async {
    final uncaught = <Object>[];
    final url = await scriptedServer((i, request) async {
      final peer = await upgrade(request);
      peer.hello('1');
      peer.notify('a', cursor: '2');
    });
    final delivered = Completer<NotifyKitNotification>();
    runZonedGuarded(() {
      final subscription = client(url).subscribe(
        onOpen: (_) => throw StateError('a bug in onOpen'),
      );
      addTearDown(subscription.close);
      subscription.notifications.listen(delivered.complete);
    }, (error, _) => uncaught.add(error));
    expect(
        (await delivered.future.timeout(const Duration(seconds: 5))).id, 'a');
    expect(uncaught, [isA<StateError>()]);
  });

  test('refused handshakes: 503 is retried, 403 is final', () async {
    final url = await scriptedServer((i, request) => i == 0
        ? refuse(request, 503, 'unavailable')
        : refuse(request, 403, 'forbidden'));
    final recorder = Recorder.start(Transport.native, client(url),
        initialDelay: const Duration(milliseconds: 50));
    await recorder.until('close', (r) => r.closes.isNotEmpty);

    expect(recorder.reconnects.single.error,
        isA<ApiException>().having((e) => e.status, 'status', 503));
    expect(recorder.reconnects.single.delay, greaterThan(Duration.zero));
    final error = recorder.closes.single;
    expect(
        error,
        isA<ApiException>()
            .having((e) => e.status, 'status', 403)
            .having((e) => e.code, 'code', 'forbidden'));
    await recorder.until('the stream to end', (r) => r.streamDone);
    expect(recorder.streamErrors, [error]);
    expect(recorder.opens, isEmpty);
  });

  test(
      'renewal: before expiry, with a token that expires later '
      '(asking again with forceRefresh when needed)', () async {
    final start = DateTime.now();
    final cached = token(start.add(const Duration(seconds: 2)));
    final calls = <bool>[];
    final peers = <Peer>[];
    final url = await scriptedServer((i, request) async {
      final peer = await upgrade(request);
      peers.add(peer);
      peer.hello('1');
    });
    final recorder = Recorder.start(
      Transport.native,
      client(url, tokenProvider: ({required forceRefresh}) {
        calls.add(forceRefresh);
        // A cache that hands out the same token until forced.
        return forceRefresh
            ? token(DateTime.now().add(const Duration(seconds: 30)))
            : cached;
      }),
    );
    await recorder.opened();
    final peer = peers.single;
    expect(peer.request.headers.value('authorization'), 'Bearer $cached');

    final renewal = await peer.next('authenticate');
    final renewedAt = DateTime.now().difference(start);
    // At exp − lifetime / 2: about 1 s in.
    expect(renewedAt.inMilliseconds, inInclusiveRange(800, 1900));
    expect(calls, [false, false, true]);
    expect(renewal['token'], isNot(cached));
    expect(recorder.reconnects, isEmpty);
  });

  test(
      'a refused renewal: the socket closes with 4001 at expiry and the '
      'subscription reconnects with a fresh token', () async {
    final calls = <bool>[];
    final requests = <HttpRequest>[];
    final url = await scriptedServer((i, request) async {
      requests.add(request);
      final peer = await upgrade(request);
      peer.hello(i == 0 ? '1' : '2');
      if (i == 0) {
        peer.notify('a', cursor: '2');
        await peer.next('authenticate');
        peer.send({'op': 'error', 'code': 'invalid_token', 'message': 'no'});
        await Future<void>.delayed(const Duration(milliseconds: 200));
        peer.send({'op': 'reauthenticate', 'reason': 'token_expired'});
        await peer.socket.close(4001, 'credentials expired');
      }
    });
    final recorder = Recorder.start(
      Transport.native,
      client(url, tokenProvider: ({required forceRefresh}) {
        calls.add(forceRefresh);
        return token(DateTime.now().add(Duration(seconds: calls.length)));
      }),
    );
    await recorder.opened(2);

    expect(recorder.reconnects.single.delay, Duration.zero);
    expect(recorder.reconnects.single.error.message, contains('expired'));
    expect(calls.last, isTrue, reason: 'the reconnect forces a fresh token');
    expect(requests[1].uri.queryParameters['last_event_id'], '2');
    expect(recorder.opens[1].resumedFrom, '2');
  });
}
