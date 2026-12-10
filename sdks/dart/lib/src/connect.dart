import 'package:web_socket_channel/web_socket_channel.dart';

import 'errors.dart';

/// Opens a WebSocket to [uri] within [timeout], sending [headers] if the
/// platform allows. Throws [HandshakeRejected] when the server answered
/// with an error status, [HandshakeFailed] when it is unknown why.
typedef Connector = Future<WebSocketChannel> Function(
    Uri uri, Map<String, String> headers, Duration timeout);

/// The server refused the upgrade with an HTTP error.
class HandshakeRejected implements Exception {
  HandshakeRejected(this.error);
  final ApiException error;
}

/// The handshake failed and the platform doesn't say why (browsers hide
/// the status of a failed WebSocket handshake).
class HandshakeFailed implements Exception {
  HandshakeFailed(this.cause);
  final Object cause;

  @override
  String toString() => 'WebSocket handshake failed: $cause';
}

/// Through `package:web_socket_channel`: every platform, but no request
/// headers and no status on failure. Credentials go in the query.
Future<WebSocketChannel> channelConnect(
    Uri uri, Map<String, String> headers, Duration timeout) async {
  final channel = WebSocketChannel.connect(uri);
  try {
    await channel.ready.timeout(timeout);
  } on Object catch (err) {
    // The sink may be half-open; make sure nothing lingers.
    channel.sink.close().ignore();
    throw HandshakeFailed(err);
  }
  return channel;
}
