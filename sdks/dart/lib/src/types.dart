import 'errors.dart';

/// Who inside the tenant receives a notification.
sealed class Target {
  const Target._();

  /// One user.
  const factory Target.user(String id) = UserTarget;

  /// Up to 1,000 users.
  factory Target.users(Iterable<String> ids) = UsersTarget;

  /// Every user of the tenant.
  const factory Target.broadcast() = BroadcastTarget;

  Map<String, Object?> toJson();
}

final class UserTarget extends Target {
  const UserTarget(this.id) : super._();

  final String id;

  @override
  Map<String, Object?> toJson() => {'type': 'user', 'id': id};
}

final class UsersTarget extends Target {
  UsersTarget(Iterable<String> ids)
      : ids = List.unmodifiable(ids),
        super._();

  final List<String> ids;

  @override
  Map<String, Object?> toJson() => {'type': 'users', 'ids': ids};
}

final class BroadcastTarget extends Target {
  const BroadcastTarget() : super._();

  @override
  Map<String, Object?> toJson() => {'type': 'broadcast'};
}

/// How a notification is delivered.
enum DeliveryMode {
  /// Delivered to whoever is connected, never stored. The default.
  ephemeral,

  /// Stored before `publish` returns, replayed to clients that reconnect,
  /// and kept in each recipient's inbox.
  durable,
}

/// A notification to publish.
class PublishRequest {
  const PublishRequest({
    required this.tenantId,
    required this.target,
    required this.eventType,
    this.deliveryMode = DeliveryMode.ephemeral,
    this.idempotencyKey,
    this.payload,
    this.channels,
  });

  final String tenantId;
  final Target target;

  /// `ORDER_COMPLETED`.
  final String eventType;
  final DeliveryMode deliveryMode;

  /// Deduplicates durable notifications within the tenant: a repeat
  /// returns the first receipt with `duplicate: true` and is not delivered
  /// again. Durable notifications without one get a random key, so the
  /// client can retry them safely.
  final String? idempotencyKey;

  /// Any JSON-encodable value.
  final Object? payload;

  /// External delivery besides streams and the inbox: a push to the
  /// recipients' devices, an email. Durable notifications only.
  final Channels? channels;

  /// The wire form, with [key] as the idempotency key.
  Map<String, Object?> toJson(String? key) => {
        'tenant_id': tenantId,
        'target': target.toJson(),
        'event_type': eventType,
        'delivery_mode': deliveryMode.name,
        if (key != null) 'idempotency_key': key,
        'payload': payload,
        if (channels case final channels?) 'channels': channels.toJson(),
      };
}

/// External delivery a durable notification asks for. The server validates
/// the content (`422 invalid_notification`) and refuses channels it doesn't
/// have (`422 channel_unavailable`). Webhooks aren't requested here: they
/// are subscriptions configured on the server.
class Channels {
  const Channels({this.push, this.email});

  /// To every registered device of every recipient.
  final PushMessage? push;

  /// To the listed addresses, one message each.
  final EmailMessage? email;

  Map<String, Object?> toJson() => {
        if (push case final push?) 'push': push.toJson(),
        if (email case final email?) 'email': email.toJson(),
      };
}

/// A push notification: [title] and [body], plus key/value [data] for the
/// app (FCM `data`, APNs custom keys).
class PushMessage {
  const PushMessage({
    required this.title,
    required this.body,
    this.data = const {},
  });

  final String title;
  final String body;
  final Map<String, String> data;

  Map<String, Object?> toJson() => {
        'title': title,
        'body': body,
        if (data.isNotEmpty) 'data': data,
      };
}

/// An email, sent to each address in [to] separately. At least one of
/// [text] and [html] is required.
class EmailMessage {
  const EmailMessage({
    required this.to,
    required this.subject,
    this.text,
    this.html,
    this.replyTo,
  });

  final List<String> to;
  final String subject;
  final String? text;
  final String? html;
  final String? replyTo;

  Map<String, Object?> toJson() => {
        'to': to,
        'subject': subject,
        if (text case final text?) 'text': text,
        if (html case final html?) 'html': html,
        if (replyTo case final replyTo?) 'reply_to': replyTo,
      };
}

/// A push device registered by the authenticated user.
class Device {
  const Device({
    required this.platform,
    required this.token,
    required this.registeredAt,
  });

  factory Device.fromJson(Object? json) {
    if (json is Map &&
        json['platform'] is String &&
        json['token'] is String &&
        json['registered_at'] is String) {
      final registeredAt = DateTime.tryParse(json['registered_at'] as String);
      if (registeredAt != null) {
        return Device(
          platform: json['platform'] as String,
          token: json['token'] as String,
          registeredAt: registeredAt,
        );
      }
    }
    throw _unexpected('device', json);
  }

  /// `fcm` or `apns`.
  final String platform;
  final String token;
  final DateTime registeredAt;

  @override
  String toString() => 'Device($platform, $token)';
}

/// Where one external delivery stands.
enum DeliveryState {
  /// Waiting for its first or next attempt.
  pending,
  delivered,

  /// Given up: a permanent error, or out of attempts.
  failed,
}

/// One external delivery of a notification.
class DeliveryStatus {
  const DeliveryStatus({
    required this.channel,
    required this.destination,
    this.recipient,
    required this.state,
    required this.attempts,
    this.lastError,
    this.nextAttemptAt,
    this.deliveredAt,
  });

  factory DeliveryStatus.fromJson(Object? json) {
    if (json is Map &&
        json['channel'] is String &&
        json['destination'] is String &&
        json['attempts'] is int &&
        (json['recipient'] == null || json['recipient'] is String) &&
        (json['last_error'] == null || json['last_error'] is String)) {
      final state = DeliveryState.values
          .where((state) => state.name == json['state'])
          .firstOrNull;
      final next = _optionalTime(json['next_attempt_at']);
      final delivered = _optionalTime(json['delivered_at']);
      if (state != null && next.$1 && delivered.$1) {
        return DeliveryStatus(
          channel: json['channel'] as String,
          destination: json['destination'] as String,
          recipient: json['recipient'] as String?,
          state: state,
          attempts: json['attempts'] as int,
          lastError: json['last_error'] as String?,
          nextAttemptAt: next.$2,
          deliveredAt: delivered.$2,
        );
      }
    }
    throw _unexpected('delivery', json);
  }

  /// `webhook`, `email`, `push`, …
  final String channel;

  /// A webhook endpoint's name, an email address, or a device
  /// (`fcm:…a1b2c3`: push tokens come back masked).
  final String destination;

  /// For push: whose device it is.
  final String? recipient;
  final DeliveryState state;
  final int attempts;
  final String? lastError;

  /// For pending deliveries.
  final DateTime? nextAttemptAt;
  final DateTime? deliveredAt;

  @override
  String toString() =>
      'DeliveryStatus($channel → $destination: ${state.name}, $attempts attempt(s))';
}

/// What became of a durable notification's external deliveries.
class DeliveryReport {
  const DeliveryReport({required this.dispatching, required this.deliveries});

  factory DeliveryReport.fromJson(Object? json) {
    if (json is Map &&
        json['dispatching'] is bool &&
        json['deliveries'] is List) {
      return DeliveryReport(
        dispatching: json['dispatching'] as bool,
        deliveries: [
          for (final delivery in json['deliveries'] as List)
            DeliveryStatus.fromJson(delivery),
        ],
      );
    }
    throw _unexpected('delivery report', json);
  }

  /// Still waiting to be dispatched: its deliveries aren't known yet.
  final bool dispatching;
  final List<DeliveryStatus> deliveries;
}

/// `(valid, value)`: absent and null are valid and give `null`.
(bool, DateTime?) _optionalTime(Object? value) {
  if (value == null) return (true, null);
  if (value is! String) return (false, null);
  final parsed = DateTime.tryParse(value);
  return (parsed != null, parsed);
}

/// What `publish` returns.
class Receipt {
  const Receipt({required this.id, this.cursor, required this.duplicate});

  factory Receipt.fromJson(Object? json) {
    if (json is Map &&
        json['id'] is String &&
        json['duplicate'] is bool &&
        (json['cursor'] == null || json['cursor'] is String)) {
      return Receipt(
        id: json['id'] as String,
        cursor: json['cursor'] as String?,
        duplicate: json['duplicate'] as bool,
      );
    }
    throw _unexpected('receipt', json);
  }

  final String id;

  /// Durable notifications only: their position in the tenant's stream.
  final String? cursor;

  /// `true` when the idempotency key was already used: nothing new was sent.
  final bool duplicate;

  @override
  bool operator ==(Object other) =>
      other is Receipt &&
      other.id == id &&
      other.cursor == cursor &&
      other.duplicate == duplicate;

  @override
  int get hashCode => Object.hash(id, cursor, duplicate);

  @override
  String toString() =>
      'Receipt(id: $id, cursor: $cursor, duplicate: $duplicate)';
}

/// A notification as its recipients see it.
///
/// (Not `Notification`, which Flutter's widgets library already defines.)
class NotifyKitNotification {
  const NotifyKitNotification({
    required this.id,
    this.cursor,
    required this.type,
    required this.createdAt,
    this.payload,
  });

  factory NotifyKitNotification.fromJson(Object? json) {
    final fields = _NotificationFields.parse(json, 'notification');
    return NotifyKitNotification(
      id: fields.id,
      cursor: fields.cursor,
      type: fields.type,
      createdAt: fields.createdAt,
      payload: fields.payload,
    );
  }

  final String id;

  /// Durable notifications only. Opaque: compare cursors only for equality.
  final String? cursor;

  /// The event type it was published with.
  final String type;

  final DateTime createdAt;

  /// The decoded JSON payload: a `Map`, `List`, `String`, `num`, `bool` or
  /// `null`.
  final Object? payload;

  @override
  String toString() =>
      'NotifyKitNotification(id: $id, cursor: $cursor, type: $type, payload: $payload)';
}

/// A durable notification in the user's inbox, with its read state.
class InboxItem extends NotifyKitNotification {
  const InboxItem({
    required super.id,
    super.cursor,
    required super.type,
    required super.createdAt,
    super.payload,
    required this.read,
  });

  factory InboxItem.fromJson(Object? json) {
    final fields = _NotificationFields.parse(json, 'inbox item');
    final read = (json as Map)['read'];
    if (read is! bool) throw _unexpected('inbox item', json);
    return InboxItem(
      id: fields.id,
      cursor: fields.cursor,
      type: fields.type,
      createdAt: fields.createdAt,
      payload: fields.payload,
      read: read,
    );
  }

  /// Read state is per user, shared by all of their devices.
  final bool read;
}

/// One page of the inbox, newest first.
class InboxPage {
  const InboxPage({required this.items, this.nextBefore});

  factory InboxPage.fromJson(Object? json) {
    if (json is Map &&
        json['items'] is List &&
        (json['next_before'] == null || json['next_before'] is String)) {
      return InboxPage(
        items: [
          for (final item in json['items'] as List) InboxItem.fromJson(item),
        ],
        nextBefore: json['next_before'] as String?,
      );
    }
    throw _unexpected('inbox page', json);
  }

  final List<InboxItem> items;

  /// Pass as `before` for the next page; `null` on the last one.
  final String? nextBefore;
}

class _NotificationFields {
  _NotificationFields(
      this.id, this.cursor, this.type, this.createdAt, this.payload);

  static _NotificationFields parse(Object? json, String what) {
    if (json is Map &&
        json['id'] is String &&
        json['type'] is String &&
        json['created_at'] is String &&
        (json['cursor'] == null || json['cursor'] is String)) {
      final createdAt = DateTime.tryParse(json['created_at'] as String);
      if (createdAt != null) {
        return _NotificationFields(
          json['id'] as String,
          json['cursor'] as String?,
          json['type'] as String,
          createdAt,
          json['payload'],
        );
      }
    }
    throw _unexpected(what, json);
  }

  final String id;
  final String? cursor;
  final String type;
  final DateTime createdAt;
  final Object? payload;
}

NotifyKitException _unexpected(String what, Object? json) {
  var text = '$json';
  if (text.length > 200) text = text.substring(0, 200);
  return NotifyKitException('unexpected $what from the server: $text');
}

/// A tenant's webhook endpoint (`/v1/webhooks`).
class WebhookEndpoint {
  const WebhookEndpoint({
    required this.id,
    required this.url,
    required this.description,
    required this.eventTypes,
    required this.enabled,
    required this.createdAt,
    required this.updatedAt,
    this.previousSecretExpiresAt,
    this.secret,
  });

  factory WebhookEndpoint.fromJson(Object? json) {
    if (json is Map &&
        json['id'] is String &&
        json['url'] is String &&
        json['description'] is String &&
        json['event_types'] is List &&
        json['enabled'] is bool &&
        json['created_at'] is String &&
        json['updated_at'] is String) {
      final createdAt = DateTime.tryParse(json['created_at'] as String);
      final updatedAt = DateTime.tryParse(json['updated_at'] as String);
      final previous = json['previous_secret_expires_at'];
      final previousExpiresAt =
          previous is String ? DateTime.tryParse(previous) : null;
      final secret = json['secret'];
      if (createdAt != null &&
          updatedAt != null &&
          (previous == null || previousExpiresAt != null) &&
          (secret == null || secret is String) &&
          (json['event_types'] as List).every((type) => type is String)) {
        return WebhookEndpoint(
          id: json['id'] as String,
          url: json['url'] as String,
          description: json['description'] as String,
          eventTypes: List.unmodifiable(json['event_types'] as List),
          enabled: json['enabled'] as bool,
          createdAt: createdAt,
          updatedAt: updatedAt,
          previousSecretExpiresAt: previousExpiresAt,
          secret: secret as String?,
        );
      }
    }
    throw _unexpected('webhook endpoint', json);
  }

  /// `wh_…`; also the `destination` of its deliveries.
  final String id;
  final String url;
  final String description;

  /// Event types it receives; `ORDER_*` matches a prefix; empty: all.
  final List<String> eventTypes;
  final bool enabled;
  final DateTime createdAt;
  final DateTime updatedAt;

  /// Until then, a rotated-out secret signs too.
  final DateTime? previousSecretExpiresAt;

  /// The signing secret (`whsec_…`): only in what `create` and
  /// `rotateSecret` return. Verify `webhook-signature` with it.
  final String? secret;

  @override
  String toString() => 'WebhookEndpoint($id, $url, enabled: $enabled)';
}
