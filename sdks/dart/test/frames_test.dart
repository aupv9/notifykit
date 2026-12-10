import 'package:notifykit/notifykit.dart';
import 'package:notifykit/src/frames.dart';
import 'package:notifykit/src/jwt.dart';
import 'package:notifykit/src/util.dart';
import 'package:test/test.dart';

void main() {
  group('ServerFrame.parse', () {
    test('hello', () {
      final frame = ServerFrame.parse('{"op":"hello","position":"100"}');
      expect(frame,
          isA<HelloFrame>().having((f) => f.position, 'position', '100'));
    });

    test('notification: the SSE data object', () {
      final frame = ServerFrame.parse(
          '{"op":"notification","data":{"id":"a","cursor":"101","type":"ORDER_COMPLETED",'
          '"created_at":"2026-12-09T13:11:55.704210Z","payload":{"text":"héllo ✓ 🎉","n":[1,null]}}}');
      final notification = (frame as NotificationFrame).notification;
      expect(notification.id, 'a');
      expect(notification.cursor, '101');
      expect(notification.type, 'ORDER_COMPLETED');
      expect(notification.createdAt,
          DateTime.utc(2026, 12, 9, 13, 11, 55, 704, 210));
      expect(notification.payload, {
        'text': 'héllo ✓ 🎉',
        'n': [1, null],
      });
    });

    test('an ephemeral notification has no cursor; payload may be absent', () {
      final frame = ServerFrame.parse(
          '{"op":"notification","data":{"id":"b","type":"TYPING","created_at":"2026-01-01T00:00:00Z"}}');
      final notification = (frame as NotificationFrame).notification;
      expect(notification.cursor, isNull);
      expect(notification.payload, isNull);
    });

    test('the other server frames', () {
      expect(
          ServerFrame.parse('{"op":"reauthenticate","reason":"token_expired"}'),
          isA<ReauthenticateFrame>()
              .having((f) => f.reason, 'reason', 'token_expired'));
      expect(
          ServerFrame.parse(
              '{"op":"authenticated","expires_at":"2026-12-09T13:00:00Z"}'),
          isA<AuthenticatedFrame>().having(
              (f) => f.expiresAt, 'expiresAt', DateTime.utc(2026, 12, 9, 13)));
      expect(
          ServerFrame.parse('{"op":"authenticated","expires_at":null}'),
          isA<AuthenticatedFrame>()
              .having((f) => f.expiresAt, 'expiresAt', isNull));
      expect(
          ServerFrame.parse(
              '{"op":"error","code":"invalid_token","message":"expired"}'),
          isA<ErrorFrame>()
              .having((f) => f.code, 'code', 'invalid_token')
              .having((f) => f.message, 'message', 'expired'));
      expect(ServerFrame.parse('{"op":"pong"}'), isA<PongFrame>());
      expect(ServerFrame.parse('{"op":"from_the_future","x":1}'),
          isA<UnknownFrame>().having((f) => f.op, 'op', 'from_the_future'));
    });

    test('garbage is refused', () {
      for (final text in ['not json', '[]', '{"no":"op"}', '{"op":"hello"}']) {
        expect(() => ServerFrame.parse(text), throwsFormatException,
            reason: text);
      }
      expect(() => ServerFrame.parse('{"op":"notification","data":{"id":"a"}}'),
          throwsA(isA<NotifyKitException>()));
      expect(
          () => ServerFrame.parse(
              '{"op":"notification","data":{"id":"a","type":"T","created_at":"yesterday"}}'),
          throwsA(isA<NotifyKitException>()));
    });

    test('client frames', () {
      expect(ClientFrame.ping(), '{"op":"ping"}');
      expect(ClientFrame.authenticate('a"b'),
          '{"op":"authenticate","token":"a\\"b"}');
    });
  });

  group('jwtExpiry', () {
    // {"alg":"HS256"} . {"sub":"alice","exp":1798761600} . signature
    const token =
        'eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbGljZSIsImV4cCI6MTc5ODc2MTYwMH0.sig';

    test('reads exp from an unpadded base64url payload', () {
      expect(jwtExpiry(token), DateTime.utc(2027));
    });

    test('fractional exp', () {
      // {"exp":1.5}
      expect(jwtExpiry('e30.eyJleHAiOjEuNX0.s'),
          DateTime.fromMillisecondsSinceEpoch(1500, isUtc: true));
    });

    test('anything else is null', () {
      for (final value in [
        'not-a-jwt',
        'a.b',
        'e30.e30.s', // {} . {}: no exp
        'e30.eyJleHAiOiJzb29uIn0.s', // {"exp":"soon"}
        'e30.!!!.s',
        'e30.WzFd.s', // [1]
      ]) {
        expect(jwtExpiry(value), isNull, reason: value);
      }
    });
  });

  group('util', () {
    test('backoff doubles from the base, capped, with equal jitter', () {
      const base = Duration(seconds: 1);
      const max = Duration(seconds: 30);
      for (var i = 0; i < 200; i++) {
        final first = backoff(base, 0, max);
        expect(first.inMilliseconds, inInclusiveRange(500, 1000));
        final third = backoff(base, 2, max);
        expect(third.inMilliseconds, inInclusiveRange(2000, 4000));
        final capped = backoff(base, 60, max);
        expect(capped.inMilliseconds, inInclusiveRange(15000, 30000));
      }
    });

    test('Retry-After: seconds, HTTP date, nonsense', () {
      expect(parseRetryAfter('2'), const Duration(seconds: 2));
      expect(parseRetryAfter('0.25'), const Duration(milliseconds: 250));
      expect(parseRetryAfter('3600'), const Duration(seconds: 60),
          reason: 'capped');
      expect(parseRetryAfter('-1'), isNull);
      expect(parseRetryAfter('soon'), isNull);
      expect(parseRetryAfter(null), isNull);
      final inAMinute = DateTime.now().toUtc().add(const Duration(seconds: 30));
      final date = _httpDate(inAMinute);
      expect(parseRetryAfter(date)!.inSeconds, inInclusiveRange(28, 30));
      expect(parseRetryAfter('Sun, 06 Nov 1994 08:49:37 GMT'), isNull,
          reason: 'in the past');
    });

    test('UUIDs are version 4', () {
      final pattern = RegExp(
          r'^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$');
      final seen = <String>{};
      for (var i = 0; i < 100; i++) {
        final uuid = randomUuid();
        expect(uuid, matches(pattern));
        seen.add(uuid);
      }
      expect(seen, hasLength(100));
    });
  });
}

String _httpDate(DateTime utc) {
  const days = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];
  const months = [
    'Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', //
    'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec',
  ];
  String two(int n) => n.toString().padLeft(2, '0');
  return '${days[utc.weekday - 1]}, ${two(utc.day)} ${months[utc.month - 1]} '
      '${utc.year} ${two(utc.hour)}:${two(utc.minute)}:${two(utc.second)} GMT';
}
