import 'dart:math';

final _random = Random.secure();

/// "Equal jitter": half of [ceiling] fixed, half random.
Duration jittered(Duration ceiling) {
  final half = ceiling.inMicroseconds ~/ 2;
  return Duration(
      microseconds: half + (half == 0 ? 0 : _random.nextInt(half + 1)));
}

/// `min(max, base × 2^failures)` with equal jitter.
Duration backoff(Duration base, int failures, Duration max) {
  final factor = 1 << min(failures, 20);
  final micros = min(max.inMicroseconds, base.inMicroseconds * factor);
  return jittered(Duration(microseconds: micros));
}

/// RFC 4122 version 4.
String randomUuid() {
  final bytes = List<int>.generate(16, (_) => _random.nextInt(256));
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  final hex = bytes.map((b) => b.toRadixString(16).padLeft(2, '0')).join();
  return '${hex.substring(0, 8)}-${hex.substring(8, 12)}-'
      '${hex.substring(12, 16)}-${hex.substring(16, 20)}-${hex.substring(20)}';
}

/// Random bytes, for the WebSocket handshake key.
List<int> randomBytes(int length) =>
    List<int>.generate(length, (_) => _random.nextInt(256));

const _retryAfterMax = Duration(seconds: 60);

/// `Retry-After` in seconds or as an HTTP date, capped at 60 s.
Duration? parseRetryAfter(String? value) {
  if (value == null) return null;
  final seconds = double.tryParse(value.trim());
  Duration? delay;
  if (seconds != null) {
    if (seconds.isFinite && seconds >= 0) {
      delay = Duration(microseconds: (seconds * 1e6).round());
    }
  } else {
    final date = _parseHttpDate(value.trim());
    if (date != null) delay = date.difference(DateTime.now());
  }
  if (delay == null || delay.isNegative) return null;
  return delay > _retryAfterMax ? _retryAfterMax : delay;
}

const _months = {
  'Jan': 1, 'Feb': 2, 'Mar': 3, 'Apr': 4, 'May': 5, 'Jun': 6, //
  'Jul': 7, 'Aug': 8, 'Sep': 9, 'Oct': 10, 'Nov': 11, 'Dec': 12,
};

/// IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`), without `dart:io`.
DateTime? _parseHttpDate(String value) {
  final match =
      RegExp(r'^\w{3}, (\d{2}) (\w{3}) (\d{4}) (\d{2}):(\d{2}):(\d{2}) GMT$')
          .firstMatch(value);
  final month = match == null ? null : _months[match.group(2)];
  if (match == null || month == null) return null;
  int part(int index) => int.parse(match.group(index)!);
  return DateTime.utc(part(3), month, part(1), part(4), part(5), part(6));
}
