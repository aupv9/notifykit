import 'dart:convert';

/// Base class of every exception the client throws or reports.
class NotifyKitException implements Exception {
  NotifyKitException(this.message, {this.cause});

  final String message;

  /// The underlying error, if any.
  final Object? cause;

  @override
  String toString() => 'NotifyKitException: $message';
}

/// Statuses worth trying again: the server, or something in front of it, is
/// busy or restarting.
const _retryable = {408, 429, 500, 502, 503, 504};

/// The server answered with an error status.
///
/// [code] is the machine-readable `error` field of the body
/// (`invalid_notification`, `forbidden_tenant`, `unauthorized`, …), or
/// `http_<status>` when the body isn't NotifyKit's (a proxy's error page).
class ApiException extends NotifyKitException {
  ApiException(this.status, this.code, String message) : super(message);

  /// Reads `{"error", "message"}` from an error response body.
  factory ApiException.fromBody(int status, String body, {String? reason}) {
    try {
      final decoded = jsonDecode(body);
      if (decoded is Map && decoded['error'] is String) {
        final code = decoded['error'] as String;
        final message = decoded['message'];
        return ApiException(status, code, message is String ? message : code);
      }
    } on FormatException {
      // Not JSON: a proxy or load balancer answered.
    }
    var message = body.trim();
    if (message.length > 200) message = message.substring(0, 200);
    if (message.isEmpty) message = reason ?? 'request failed';
    return ApiException(status, 'http_$status', message);
  }

  final int status;
  final String code;

  /// 408, 429 and 5xx: the same request may succeed later.
  bool get retryable => _retryable.contains(status);

  @override
  String toString() => 'ApiException: $status $code: $message';
}

/// No answer: the connection failed or timed out.
class ConnectionException extends NotifyKitException {
  ConnectionException(super.message, {super.cause});

  @override
  String toString() => 'ConnectionException: $message';
}
