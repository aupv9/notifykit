// Against a local server in dev auth mode (`cargo run -p notifykit-server`):
//
//     dart run example/notifykit_example.dart
import 'package:notifykit/notifykit.dart';

Future<void> main() async {
  const url = 'http://127.0.0.1:8080';
  final alice = NotifyKit(
    baseUrl: url,
    devIdentity: const DevIdentity(tenantId: 'acme', userId: 'alice'),
  );
  final subscription = alice.subscribe(
    onOpen: (info) => print('open at ${info.position}'),
    onReconnecting: (info) =>
        print('reconnecting in ${info.delay}: ${info.error.message}'),
  );
  subscription.notifications.listen(
    (n) => print('${n.type} ${n.payload} (cursor ${n.cursor})'),
    onError: (Object error) => print('closed: $error'),
  );

  await Future<void>.delayed(const Duration(milliseconds: 500));
  final backend = NotifyKit(baseUrl: url);
  final receipt = await backend.publish(PublishRequest(
    tenantId: 'acme',
    target: const Target.user('alice'),
    eventType: 'ORDER_COMPLETED',
    deliveryMode: DeliveryMode.durable,
    payload: {'orderId': 'SO123'},
  ));
  print('published $receipt');

  await Future<void>.delayed(const Duration(seconds: 1));
  print('unread: ${await alice.inbox.unreadCount()}');
  await subscription.close();
  alice.close();
  backend.close();
}
