import 'dart:async';

import 'package:notifykit/notifykit.dart';
import 'package:notifykit/src/client.dart'
    show SubscriptionOptions, subscribeWith;
import 'package:notifykit/src/connect.dart';
import 'package:test/test.dart';

/// How a test opens a subscription.
class Transport {
  const Transport(this.name, this.open);
  final String name;
  final Subscription Function(NotifyKit client, SubscriptionOptions options)
      open;

  /// `NotifyKit.subscribe`: on the VM, the `dart:io` handshake with
  /// credentials in headers.
  static final native = Transport(
    'dart:io',
    (client, o) => client.subscribe(
      cursor: o.cursor,
      onOpen: o.onOpen,
      onReconnecting: o.onReconnecting,
      onClose: o.onClose,
      idleTimeout: o.idleTimeout,
      pingInterval: o.pingInterval,
      initialDelay: o.initialDelay,
      maxDelay: o.maxDelay,
    ),
  );

  /// What browsers use: `web_socket_channel`, credentials in the query, no
  /// status on a failed handshake.
  static final channel = Transport(
    'web_socket_channel',
    (client, o) => subscribeWith(client, o,
        connector: channelConnect, sendsHeaders: false),
  );
}

/// Records everything a subscription reports, and waits for it.
class Recorder {
  Recorder._();

  final notifications = <NotifyKitNotification>[];
  final opens = <OpenInfo>[];
  final reconnects = <ReconnectInfo>[];
  final closes = <NotifyKitException?>[];
  final streamErrors = <Object>[];
  bool streamDone = false;
  late final Subscription subscription;
  final _changes = StreamController<void>.broadcast(sync: true);

  static Recorder start(
    Transport transport,
    NotifyKit client, {
    String? cursor,
    Duration idleTimeout = const Duration(seconds: 45),
    Duration pingInterval = const Duration(seconds: 15),
    Duration initialDelay = const Duration(milliseconds: 200),
  }) {
    final recorder = Recorder._();
    void changed() => recorder._changes.add(null);
    recorder.subscription = transport.open(
      client,
      SubscriptionOptions(
        cursor: cursor,
        idleTimeout: idleTimeout,
        pingInterval: pingInterval,
        initialDelay: initialDelay,
        onOpen: (info) {
          recorder.opens.add(info);
          changed();
        },
        onReconnecting: (info) {
          recorder.reconnects.add(info);
          changed();
        },
        onClose: (error) {
          recorder.closes.add(error);
          changed();
        },
      ),
    );
    recorder.subscription.notifications.listen(
      (notification) {
        recorder.notifications.add(notification);
        changed();
      },
      onError: (Object error) {
        recorder.streamErrors.add(error);
        changed();
      },
      onDone: () {
        recorder.streamDone = true;
        changed();
      },
    );
    addTearDown(recorder.subscription.close);
    return recorder;
  }

  Future<void> until(String what, bool Function(Recorder) done,
      {Duration timeout = const Duration(seconds: 10)}) async {
    if (done(this)) return;
    final reached = Completer<void>();
    final listening = _changes.stream.listen((_) {
      if (!reached.isCompleted && done(this)) reached.complete();
    });
    try {
      await reached.future.timeout(timeout);
    } on TimeoutException {
      fail('timed out waiting for $what; got $summary');
    } finally {
      await listening.cancel();
    }
  }

  Future<void> opened([int count = 1]) =>
      until('$count open(s)', (r) => r.opens.length >= count);

  Future<void> received(int count) =>
      until('$count notification(s)', (r) => r.notifications.length >= count);

  List<Object?> get payloads => [for (final n in notifications) n.payload];

  Map<String, Object?> get summary => {
        'payloads': payloads,
        'opens': opens,
        'reconnects': reconnects,
        'closes': closes,
      };
}
