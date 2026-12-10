import 'dart:convert';

import 'types.dart';

/// A frame from `GET /v1/ws`: JSON text with an `op`.
sealed class ServerFrame {
  const ServerFrame();

  /// Throws [FormatException] for anything that isn't a frame, and
  /// `NotifyKitException` for a notification it can't read.
  static ServerFrame parse(String text) {
    final json = jsonDecode(text);
    if (json is! Map || json['op'] is! String) {
      throw FormatException('not a NotifyKit frame', text);
    }
    switch (json['op'] as String) {
      case 'hello':
        final position = json['position'];
        if (position is! String) {
          throw FormatException('hello without a position', text);
        }
        return HelloFrame(position);
      case 'notification':
        return NotificationFrame(NotifyKitNotification.fromJson(json['data']));
      case 'reauthenticate':
        return ReauthenticateFrame(json['reason'] as String? ?? '');
      case 'authenticated':
        final expiresAt = json['expires_at'];
        return AuthenticatedFrame(
            expiresAt is String ? DateTime.tryParse(expiresAt) : null);
      case 'error':
        return ErrorFrame(
          json['code'] as String? ?? 'error',
          json['message'] as String? ?? '',
        );
      case 'pong':
        return const PongFrame();
      default:
        return UnknownFrame(json['op'] as String);
    }
  }
}

/// The first frame: the stream starts after [position].
final class HelloFrame extends ServerFrame {
  const HelloFrame(this.position);
  final String position;
}

final class NotificationFrame extends ServerFrame {
  const NotificationFrame(this.notification);
  final NotifyKitNotification notification;
}

/// Credentials expired; the socket closes with 4001 next.
final class ReauthenticateFrame extends ServerFrame {
  const ReauthenticateFrame(this.reason);
  final String reason;
}

/// A renewal was accepted.
final class AuthenticatedFrame extends ServerFrame {
  const AuthenticatedFrame(this.expiresAt);
  final DateTime? expiresAt;
}

/// A client frame was refused; the socket stays open.
final class ErrorFrame extends ServerFrame {
  const ErrorFrame(this.code, this.message);
  final String code;
  final String message;
}

final class PongFrame extends ServerFrame {
  const PongFrame();
}

/// An `op` this client doesn't know (a newer server); ignored.
final class UnknownFrame extends ServerFrame {
  const UnknownFrame(this.op);
  final String op;
}

/// What the client sends.
abstract final class ClientFrame {
  static String ping() => '{"op":"ping"}';

  static String authenticate(String token) =>
      jsonEncode({'op': 'authenticate', 'token': token});
}

/// Close codes the server uses.
abstract final class CloseCode {
  /// Credentials expired.
  static const tokenExpired = 4001;

  /// Closed by the server (shutdown, or the client read too slowly).
  static const reconnect = 4002;

  /// Replay failed.
  static const internalError = 1011;
}
