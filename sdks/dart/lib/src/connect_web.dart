import 'package:web_socket_channel/web_socket_channel.dart';

import 'connect.dart';

/// Browsers can't set headers on a WebSocket: credentials go in the query.
const bool platformSendsHeaders = false;

Future<WebSocketChannel> platformConnect(
        Uri uri, Map<String, String> headers, Duration timeout) =>
    channelConnect(uri, headers, timeout);
