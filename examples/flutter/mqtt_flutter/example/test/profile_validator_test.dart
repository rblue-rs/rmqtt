import 'package:flutter_test/flutter_test.dart';
import 'package:mqtt_flutter_example/models/connection_profile.dart';
import 'package:mqtt_flutter_example/models/validation_issue.dart';
import 'package:mqtt_flutter_example/validation/profile_validator.dart';
import 'package:rmqtt_flutter/rmqtt_flutter.dart';

void main() {
  const validator = ProfileValidator();

  test('MQTT 5 keepalive 0-4 is Unsupported (6)', () {
    final profile = ConnectionProfile(
      id: 't',
      name: 't',
      host: 'broker.example.internal',
      port: 1883,
      clientId: 'c1',
      protocol: MqttProtocol.v5,
      keepAliveSeconds: 3,
    );
    final issues = validator.validate(profile);
    expect(
      issues.any((i) =>
          i.field == 'keepAlive' &&
          i.kind == ValidationKind.unsupported &&
          i.code == 6),
      isTrue,
    );
    expect(validator.hasBlocker(issues), isTrue);
  });

  test('MQTT 5 cleanSession false is Unsupported (6)', () {
    final profile = ConnectionProfile(
      id: 't',
      name: 't',
      host: 'h',
      port: 1883,
      clientId: 'c1',
      protocol: MqttProtocol.v5,
      keepAliveSeconds: 5,
      cleanSession: false,
    );
    final issues = validator.validate(profile);
    expect(
      issues.any((i) => i.field == 'cleanSession' && i.code == 6),
      isTrue,
    );
  });

  test('Will QoS 2 is Unsupported (6)', () {
    final profile = ConnectionProfile(
      id: 't',
      name: 't',
      host: 'h',
      port: 1883,
      clientId: 'c1',
      willEnabled: true,
      willTopic: 'will/t',
      willPayload: 'x',
      willQos: MqttQos.exactlyOnce,
    );
    final issues = validator.validate(profile);
    expect(issues.any((i) => i.field == 'willQos' && i.code == 6), isTrue);
  });

  test('plaintext password without allow is warn 18', () {
    final profile = ConnectionProfile(
      id: 't',
      name: 't',
      host: 'h',
      port: 1883,
      clientId: 'c1',
      password: 'secret',
      allowPlaintext: false,
    );
    final issues = validator.validate(profile);
    expect(
      issues.any((i) =>
          i.field == 'allowPlaintext' &&
          i.kind == ValidationKind.warn &&
          i.code == 18),
      isTrue,
    );
    expect(validator.hasBlocker(issues), isFalse);
  });

  test('mTLS cert/key must be paired (21)', () {
    final profile = ConnectionProfile(
      id: 't',
      name: 't',
      host: 'h',
      port: 8883,
      clientId: 'c1',
      transport: TransportKind.tls,
      mtlsEnabled: true,
      clientCertPem: '-----BEGIN CERTIFICATE-----\nABC\n-----END CERTIFICATE-----',
      clientKeyPem: '',
    );
    final issues = validator.validate(profile);
    expect(issues.any((i) => i.field == 'mtls' && i.code == 21), isTrue);
  });

  test('WS path must be absolute without query', () {
    final profile = ConnectionProfile(
      id: 't',
      name: 't',
      host: 'h',
      port: 8083,
      clientId: 'c1',
      transport: TransportKind.ws,
      wsPath: 'mqtt?x=1',
    );
    final issues = validator.validate(profile);
    expect(issues.any((i) => i.field == 'wsPath' && i.code == 1), isTrue);
  });

  test('Will payload over 65535 bytes is InvalidArgument (1)', () {
    final profile = ConnectionProfile(
      id: 't',
      name: 't',
      host: 'h',
      port: 1883,
      clientId: 'c1',
      willEnabled: true,
      willTopic: 'will/t',
      willPayload: 'a' * 65536,
      willQos: MqttQos.atMostOnce,
    );
    final issues = validator.validate(profile);
    expect(
      issues.any((i) => i.field == 'willPayload' && i.code == 1),
      isTrue,
    );
  });

  test('MQTT 3.1.1 keepalive 0 is allowed', () {
    final profile = ConnectionProfile(
      id: 't',
      name: 't',
      host: 'h',
      port: 1883,
      clientId: 'c1',
      protocol: MqttProtocol.v311,
      keepAliveSeconds: 0,
    );
    final issues = validator.validate(profile);
    expect(issues.where((i) => i.field == 'keepAlive'), isEmpty);
    expect(validator.hasBlocker(issues), isFalse);
  });
}
