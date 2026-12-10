/// The web connector in a real browser: `test/browser/smoke.dart`, compiled
/// to JavaScript, against the harness's servers on another origin.
///
///   CHROME=/path/to/chrome python3 ../harness/run.py -- dart test test/browser_test.dart
///
/// Any Chromium works (Chrome, Edge, Playwright's chrome-headless-shell).
@TestOn('vm')
library;

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:test/test.dart';

final _env = Platform.environment;
final _chrome = _env['CHROME'] ?? '';
final _dev = _env['NOTIFYKIT_TEST_URL'] ?? '';
final _control = _env['NOTIFYKIT_TEST_CONTROL'] ?? '';

Future<Object?> _call(String method, String path, [Object? body]) async {
  final client = HttpClient();
  try {
    final request = await client.openUrl(method, Uri.parse('$_control$path'));
    if (body != null) {
      // With a length: the harness's control endpoint doesn't read chunks.
      final bytes = utf8.encode(jsonEncode(body));
      request.contentLength = bytes.length;
      request.add(bytes);
    }
    final response = await request.close();
    final text = await response.transform(utf8.decoder).join();
    return text.isEmpty ? null : jsonDecode(text);
  } finally {
    client.close();
  }
}

void main() {
  test(
    'web connector in a browser: live, resume, rejected cursor, in-band renewal',
    () async {
      final temp = await Directory.systemTemp.createTemp('notifykit-dart-web');
      addTearDown(() => temp.delete(recursive: true));
      final js = '${temp.path}/smoke.js';
      final compiled = await Process.run(Platform.resolvedExecutable,
          ['compile', 'js', '-O1', '-o', js, 'test/browser/smoke.dart']);
      expect(compiled.exitCode, 0,
          reason: '${compiled.stdout}${compiled.stderr}');

      final proxy =
          (await _call('POST', '/proxies', {'upstream': 'jwt'})) as Map;
      addTearDown(() => _call('DELETE', '/proxies/${proxy['id']}'));

      final result = Completer<Map<String, Object?>>();
      final page = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      addTearDown(() => page.close(force: true));
      page.listen((request) async {
        final response = request.response;
        switch (request.uri.path) {
          case '/result':
            result.complete(jsonDecode(await utf8.decodeStream(request))
                as Map<String, Object?>);
          case '/token':
            final claims = jsonDecode(await utf8.decodeStream(request));
            response.headers.contentType = ContentType.json;
            response.write(jsonEncode(await _call('POST', '/token', claims)));
          case '/smoke.js':
            response.headers.contentType =
                ContentType('text', 'javascript', charset: 'utf-8');
            await response.addStream(File(js).openRead());
          default:
            response.headers.contentType = ContentType.html;
            response.write(
                '<!doctype html><meta charset="utf-8"><script defer src="/smoke.js"></script>');
        }
        await response.close();
      });

      final suffix = Random().nextInt(1 << 32).toRadixString(36);
      final url =
          Uri.parse('http://127.0.0.1:${page.port}/').replace(queryParameters: {
        'dev': _dev,
        'jwt': proxy['url'] as String,
        'jwtDirect': Platform.environment['NOTIFYKIT_TEST_JWT_URL']!,
        'tenant': 'web-$suffix',
        'user': 'u-$suffix',
      });
      final profile = await Directory.systemTemp.createTemp('notifykit-chrome');
      final browser = await Process.start(_chrome, [
        '--headless',
        '--disable-gpu',
        '--no-first-run',
        '--no-default-browser-check',
        '--user-data-dir=${profile.path}',
        '$url',
      ]);
      addTearDown(() async {
        browser.kill();
        await browser.exitCode;
        // Chromium's helper processes can still write to the profile for a
        // moment after the main one exits (seen on Linux): retry, and leave
        // a temporary directory behind rather than fail the test over it.
        for (var attempt = 0; attempt < 20; attempt++) {
          try {
            await profile.delete(recursive: true);
            return;
          } on FileSystemException {
            await Future<void>.delayed(const Duration(milliseconds: 100));
          }
        }
      });
      unawaited(browser.stdout.drain<void>());
      unawaited(browser.stderr.drain<void>());

      final outcome = await result.future.timeout(const Duration(seconds: 40));
      expect(outcome['ok'], isTrue,
          reason:
              '${outcome['error']}\n${(outcome['log'] as List).join('\n')}');
      expect(outcome['live'], {
        'idMatches': true,
        'cursorMatches': true,
        'payload': {'text': 'héllo ✓', 'n': 1},
      });
      expect(outcome['resume'], {
        'resumedFromSaved': true,
        'payload': {'n': 2},
      });
      // The browser hides the 400: the client found out by probing.
      expect(outcome['rejectedCursor'], {
        'reported': contains(startsWith('400')),
        'resumedFrom': null,
        'payload': {'n': 3},
      });
      final renewal = outcome['renewal'] as Map;
      expect(renewal['type'], 'AFTER_EXPIRY');
      expect(renewal['opens'], 1, reason: 'renewed in-band, never reopened');
      expect(renewal['providerCalls'] as int, greaterThanOrEqualTo(2));
      final stats = (await _call('GET', '/proxies/${proxy['id']}')) as Map;
      expect(stats['total'], 1, reason: 'one WebSocket for the whole session');
    },
    skip: _chrome.isEmpty || _dev.isEmpty
        ? 'set CHROME and run through the harness (see the file comment)'
        : false,
    timeout: const Timeout(Duration(minutes: 2)),
  );
}
