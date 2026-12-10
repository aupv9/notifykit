import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:web_socket_channel/io.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

import 'connect.dart';
import 'errors.dart';
import 'util.dart';

/// `dart:io` sends credentials as headers, so tokens stay out of URLs.
const bool platformSendsHeaders = true;

/// The handshake done by hand with `HttpClient`, so a refusal comes back
/// with its status and body (`401`, `400 invalid_last_event_id`, …), which
/// `WebSocket.connect` throws away.
Future<WebSocketChannel> platformConnect(
    Uri uri, Map<String, String> headers, Duration timeout) async {
  final client = HttpClient()..connectionTimeout = timeout;
  try {
    final request = await client
        .openUrl(
            'GET', uri.replace(scheme: uri.scheme == 'wss' ? 'https' : 'http'))
        .timeout(timeout);
    request
      ..followRedirects = false
      ..persistentConnection = true;
    request.headers
      ..set(HttpHeaders.connectionHeader, 'Upgrade')
      ..set(HttpHeaders.upgradeHeader, 'websocket')
      ..set('Sec-WebSocket-Version', '13')
      ..set('Sec-WebSocket-Key', base64.encode(randomBytes(16)));
    headers.forEach(request.headers.set);
    final response = await request.close().timeout(timeout);
    if (response.statusCode != HttpStatus.switchingProtocols) {
      final body = await utf8.decoder
          .bind(response)
          .join()
          .timeout(timeout, onTimeout: () => '');
      throw HandshakeRejected(ApiException.fromBody(
        response.statusCode,
        body,
        reason: response.reasonPhrase,
      ));
    }
    if (response.headers.value(HttpHeaders.upgradeHeader)?.toLowerCase() !=
        'websocket') {
      throw ConnectionException('the server answered 101 without upgrading');
    }
    final socket = await response.detachSocket();
    final webSocket = WebSocket.fromUpgradedSocket(
      socket,
      serverSide: false,
      // No extension was offered, so none was agreed.
      compression: CompressionOptions.compressionOff,
    );
    return IOWebSocketChannel(webSocket);
  } on HandshakeRejected {
    rethrow;
  } on NotifyKitException {
    rethrow;
  } on Exception catch (err) {
    throw ConnectionException('WebSocket handshake failed: $err', cause: err);
  } finally {
    // Detached sockets are no longer the client's.
    client.close();
  }
}
