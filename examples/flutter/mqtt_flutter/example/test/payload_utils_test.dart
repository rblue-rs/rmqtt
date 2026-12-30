import 'dart:convert';
import 'dart:typed_data';

import 'package:flutter_test/flutter_test.dart';
import 'package:mqtt_flutter_example/models/connection_profile.dart';

void main() {
  test('prettyJsonOrNull formats valid JSON', () {
    final pretty = prettyJsonOrNull('{"a":1,"b":[2]}');
    expect(pretty, contains('\n'));
    expect(pretty, contains('"a": 1'));
  });

  test('prettyJsonOrNull returns null for invalid JSON', () {
    expect(prettyJsonOrNull('{'), isNull);
  });

  test('hex encode/decode round trip', () {
    final bytes = encodePayload('01 A4 00 2F', PayloadFormat.hex);
    expect(bytes, Uint8List.fromList([0x01, 0xa4, 0x00, 0x2f]));
    expect(
      decodePayloadPreview(bytes, PayloadFormat.hex),
      '01 A4 00 2F',
    );
  });

  test('text payload uses utf8 bytes', () {
    final bytes = encodePayload('你好', PayloadFormat.text);
    expect(bytes, utf8.encode('你好'));
  });

  test('isValidHex rejects odd length', () {
    expect(isValidHex('ABC'), isFalse);
    expect(isValidHex('ABCD'), isTrue);
  });
}
