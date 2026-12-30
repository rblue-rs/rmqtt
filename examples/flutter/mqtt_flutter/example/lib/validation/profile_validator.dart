import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import '../models/connection_profile.dart';
import '../models/validation_issue.dart';

/// Client-side validation mirroring brief/handoff API honesty rules.
class ProfileValidator {
  const ProfileValidator();

  static const int maxTopicBytes = 65535;
  static const int maxPublishBytes = 65536;
  static const int maxWillBytes = 65535;
  static const int maxPemBytes = 65536;
  static const int maxWsPathBytes = 2048;
  static const int maxSubscriptionKeys = 128;
  static const int maxSubscriptionBytes = 262144;

  List<ValidationIssue> validate(ConnectionProfile f) {
    final issues = <ValidationIssue>[];

    void add(
      String field,
      ValidationKind kind,
      int code,
      String message,
    ) {
      issues.add(ValidationIssue(
        field: field,
        kind: kind,
        code: code,
        message: message,
      ));
    }

    if (f.host.trim().isEmpty) {
      add('host', ValidationKind.error, 1, 'Host 不能为空');
    }
    if (f.port < 1 || f.port > 65535) {
      add('port', ValidationKind.error, 1, 'Port 须为 1–65535');
    }
    if (f.clientId.trim().isEmpty) {
      add('clientId', ValidationKind.error, 1, 'Client ID 不能为空');
    } else if (utf8ByteLength(f.clientId) > maxTopicBytes) {
      add('clientId', ValidationKind.error, 1, '超过 65535 字节');
    }

    if (f.transport.usesWebSocket) {
      final p = f.wsPath;
      if (!p.startsWith('/') ||
          RegExp(r'[?#]|@').hasMatch(p) ||
          utf8ByteLength(p) > maxWsPathBytes) {
        add(
          'wsPath',
          ValidationKind.error,
          1,
          '须为以 / 开头的绝对路径（无 ?/#/@，≤2048 B）',
        );
      }
    }

    if (f.keepAliveSeconds < 0 || f.keepAliveSeconds > 65535) {
      add('keepAlive', ValidationKind.error, 1, 'Keepalive 须为 0–65535');
    } else if (f.protocol == MqttProtocol.v5 &&
        f.keepAliveSeconds >= 0 &&
        f.keepAliveSeconds <= 4) {
      add(
        'keepAlive',
        ValidationKind.unsupported,
        6,
        'MQTT 5 不支持 0–4s（需 5–65535s）',
      );
    }

    if (f.protocol == MqttProtocol.v5 && !f.cleanSession) {
      add(
        'cleanSession',
        ValidationKind.unsupported,
        6,
        'MQTT 5 仅支持 Clean Start = true',
      );
    }

    if (!f.transport.usesTls && f.password.isNotEmpty && !f.allowPlaintext) {
      add(
        'allowPlaintext',
        ValidationKind.warn,
        18,
        '未允许明文密码，连接将返回代码 18',
      );
    }

    if (f.transport.usesTls) {
      if (f.caMode == CaMode.custom) {
        final pem = f.caPem.trim();
        if (pem.isEmpty ||
            !pem.contains('BEGIN CERTIFICATE') ||
            utf8ByteLength(pem) > maxPemBytes) {
          add('caPem', ValidationKind.error, 1, '需有效 PEM 证书（≤65536 B）');
        }
      }
      if (f.mtlsEnabled) {
        final cert = f.clientCertPem.trim();
        final key = f.clientKeyPem.trim();
        if ((cert.isNotEmpty && key.isEmpty) ||
            (cert.isEmpty && key.isNotEmpty)) {
          add('mtls', ValidationKind.error, 21, '客户端证书与私钥必须成对填写');
        } else if (cert.isEmpty && key.isEmpty) {
          add('mtls', ValidationKind.error, 20, '请填写客户端证书与私钥 PEM');
        } else if (!cert.contains('BEGIN CERTIFICATE') ||
            !key.contains('PRIVATE KEY')) {
          add('mtls', ValidationKind.error, 20, 'PEM 格式无法解析');
        } else if (utf8ByteLength(cert) > maxPemBytes ||
            utf8ByteLength(key) > maxPemBytes) {
          add('mtls', ValidationKind.error, 1, 'PEM 超过 65536 B 上限');
        }
      }
    }

    if (f.willEnabled) {
      if (f.willTopic.trim().isEmpty) {
        add('willTopic', ValidationKind.error, 1, 'Will Topic 不能为空');
      }
      if (f.willQos == MqttQos.exactlyOnce) {
        add('willQos', ValidationKind.unsupported, 6, 'Will 不支持 QoS 2');
      }
      final wBytes = f.willFormat == PayloadFormat.hex
          ? hexByteLength(f.willPayload)
          : utf8ByteLength(f.willPayload);
      if (f.willFormat == PayloadFormat.hex &&
          f.willPayload.isNotEmpty &&
          !isValidHex(f.willPayload)) {
        add('willPayload', ValidationKind.error, 1, 'Hex 格式无效');
      } else if (wBytes > maxWillBytes) {
        add('willPayload', ValidationKind.error, 1, 'Will 载荷上限 65535 B');
      }
    }

    if (f.reconnectEnabled && f.maxAttempts < 1) {
      add('maxAttempts', ValidationKind.error, 1, '最大次数须 ≥ 1');
    }

    return issues;
  }

  bool hasBlocker(List<ValidationIssue> issues) =>
      issues.any((i) => i.blocksConnect);

  List<ValidationIssue> unsupportedOnly(List<ValidationIssue> issues) =>
      issues.where((i) => i.kind == ValidationKind.unsupported).toList();
}
