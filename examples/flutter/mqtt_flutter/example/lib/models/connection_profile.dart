import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:rmqtt_flutter/rmqtt_flutter.dart';

enum TransportKind { tcp, tls, ws, wss }

enum CaMode { system, custom }

enum PayloadFormat { json, text, hex }

extension TransportKindX on TransportKind {
  bool get usesTls => this == TransportKind.tls || this == TransportKind.wss;
  bool get usesWebSocket =>
      this == TransportKind.ws || this == TransportKind.wss;

  String get label {
    switch (this) {
      case TransportKind.tcp:
        return 'TCP';
      case TransportKind.tls:
        return 'TLS';
      case TransportKind.ws:
        return 'WS';
      case TransportKind.wss:
        return 'WSS';
    }
  }

  int get defaultPort {
    switch (this) {
      case TransportKind.tcp:
        return 1883;
      case TransportKind.tls:
        return 8883;
      case TransportKind.ws:
        return 8083;
      case TransportKind.wss:
        return 8084;
    }
  }
}

extension MqttProtocolX on MqttProtocol {
  String get shortLabel {
    switch (this) {
      case MqttProtocol.v311:
        return 'v3.1.1';
      case MqttProtocol.v5:
        return 'v5';
    }
  }

  String get fullLabel {
    switch (this) {
      case MqttProtocol.v311:
        return 'MQTT 3.1.1';
      case MqttProtocol.v5:
        return 'MQTT 5';
    }
  }
}

extension MqttQosX on MqttQos {
  int get code {
    switch (this) {
      case MqttQos.atMostOnce:
        return 0;
      case MqttQos.atLeastOnce:
        return 1;
      case MqttQos.exactlyOnce:
        return 2;
    }
  }

  static MqttQos fromCode(int code) {
    switch (code) {
      case 0:
        return MqttQos.atMostOnce;
      case 1:
        return MqttQos.atLeastOnce;
      case 2:
        return MqttQos.exactlyOnce;
      default:
        throw ArgumentError.value(code, 'code');
    }
  }
}

class ConnectionProfile {
  ConnectionProfile({
    required this.id,
    required this.name,
    required this.host,
    required this.port,
    required this.clientId,
    this.protocol = MqttProtocol.v311,
    this.transport = TransportKind.tcp,
    this.wsPath = '/mqtt',
    this.keepAliveSeconds = 0,
    this.cleanSession = true,
    this.username = '',
    this.password = '',
    this.allowPlaintext = false,
    this.caMode = CaMode.system,
    this.caPem = '',
    this.mtlsEnabled = false,
    this.clientCertPem = '',
    this.clientKeyPem = '',
    this.willEnabled = false,
    this.willTopic = '',
    this.willPayload = '',
    this.willFormat = PayloadFormat.text,
    this.willQos = MqttQos.atMostOnce,
    this.willRetain = false,
    this.reconnectEnabled = false,
    this.maxAttempts = 8,
    this.baseDelaySeconds = 1,
    this.maxDelaySeconds = 30,
  });

  final String id;
  String name;
  String host;
  int port;
  String clientId;
  MqttProtocol protocol;
  TransportKind transport;
  String wsPath;
  int keepAliveSeconds;
  bool cleanSession;
  String username;
  String password;
  bool allowPlaintext;
  CaMode caMode;
  String caPem;
  bool mtlsEnabled;
  String clientCertPem;
  String clientKeyPem;
  bool willEnabled;
  String willTopic;
  String willPayload;
  PayloadFormat willFormat;
  MqttQos willQos;
  bool willRetain;
  bool reconnectEnabled;
  int maxAttempts;
  int baseDelaySeconds;
  int maxDelaySeconds;

  String get endpointLabel {
    final hostPart =
        host.length > 28 ? '${host.substring(0, 25)}...' : host;
    return '$hostPart:$port';
  }

  ConnectionProfile copyWith({
    String? id,
    String? name,
    String? host,
    int? port,
    String? clientId,
    MqttProtocol? protocol,
    TransportKind? transport,
    String? wsPath,
    int? keepAliveSeconds,
    bool? cleanSession,
    String? username,
    String? password,
    bool? allowPlaintext,
    CaMode? caMode,
    String? caPem,
    bool? mtlsEnabled,
    String? clientCertPem,
    String? clientKeyPem,
    bool? willEnabled,
    String? willTopic,
    String? willPayload,
    PayloadFormat? willFormat,
    MqttQos? willQos,
    bool? willRetain,
    bool? reconnectEnabled,
    int? maxAttempts,
    int? baseDelaySeconds,
    int? maxDelaySeconds,
  }) {
    return ConnectionProfile(
      id: id ?? this.id,
      name: name ?? this.name,
      host: host ?? this.host,
      port: port ?? this.port,
      clientId: clientId ?? this.clientId,
      protocol: protocol ?? this.protocol,
      transport: transport ?? this.transport,
      wsPath: wsPath ?? this.wsPath,
      keepAliveSeconds: keepAliveSeconds ?? this.keepAliveSeconds,
      cleanSession: cleanSession ?? this.cleanSession,
      username: username ?? this.username,
      password: password ?? this.password,
      allowPlaintext: allowPlaintext ?? this.allowPlaintext,
      caMode: caMode ?? this.caMode,
      caPem: caPem ?? this.caPem,
      mtlsEnabled: mtlsEnabled ?? this.mtlsEnabled,
      clientCertPem: clientCertPem ?? this.clientCertPem,
      clientKeyPem: clientKeyPem ?? this.clientKeyPem,
      willEnabled: willEnabled ?? this.willEnabled,
      willTopic: willTopic ?? this.willTopic,
      willPayload: willPayload ?? this.willPayload,
      willFormat: willFormat ?? this.willFormat,
      willQos: willQos ?? this.willQos,
      willRetain: willRetain ?? this.willRetain,
      reconnectEnabled: reconnectEnabled ?? this.reconnectEnabled,
      maxAttempts: maxAttempts ?? this.maxAttempts,
      baseDelaySeconds: baseDelaySeconds ?? this.baseDelaySeconds,
      maxDelaySeconds: maxDelaySeconds ?? this.maxDelaySeconds,
    );
  }

  Map<String, dynamic> toJson() => {
        'id': id,
        'name': name,
        'host': host,
        'port': port,
        'clientId': clientId,
        'protocol': protocol.name,
        'transport': transport.name,
        'wsPath': wsPath,
        'keepAliveSeconds': keepAliveSeconds,
        'cleanSession': cleanSession,
        'username': username,
        'password': password,
        'allowPlaintext': allowPlaintext,
        'caMode': caMode.name,
        'caPem': caPem,
        'mtlsEnabled': mtlsEnabled,
        'clientCertPem': clientCertPem,
        'clientKeyPem': clientKeyPem,
        'willEnabled': willEnabled,
        'willTopic': willTopic,
        'willPayload': willPayload,
        'willFormat': willFormat.name,
        'willQos': willQos.code,
        'willRetain': willRetain,
        'reconnectEnabled': reconnectEnabled,
        'maxAttempts': maxAttempts,
        'baseDelaySeconds': baseDelaySeconds,
        'maxDelaySeconds': maxDelaySeconds,
      };

  factory ConnectionProfile.fromJson(Map<String, dynamic> json) {
    return ConnectionProfile(
      id: json['id'] as String,
      name: json['name'] as String? ?? '未命名',
      host: json['host'] as String? ?? '',
      port: json['port'] as int? ?? 1883,
      clientId: json['clientId'] as String? ?? randomClientId(),
      protocol: (json['protocol'] as String?) == 'v5'
          ? MqttProtocol.v5
          : MqttProtocol.v311,
      transport: TransportKind.values.firstWhere(
        (t) => t.name == json['transport'],
        orElse: () => TransportKind.tcp,
      ),
      wsPath: json['wsPath'] as String? ?? '/mqtt',
      keepAliveSeconds: json['keepAliveSeconds'] as int? ?? 0,
      cleanSession: json['cleanSession'] as bool? ?? true,
      username: json['username'] as String? ?? '',
      password: json['password'] as String? ?? '',
      allowPlaintext: json['allowPlaintext'] as bool? ?? false,
      caMode: (json['caMode'] as String?) == 'custom'
          ? CaMode.custom
          : CaMode.system,
      caPem: json['caPem'] as String? ?? '',
      mtlsEnabled: json['mtlsEnabled'] as bool? ?? false,
      clientCertPem: json['clientCertPem'] as String? ?? '',
      clientKeyPem: json['clientKeyPem'] as String? ?? '',
      willEnabled: json['willEnabled'] as bool? ?? false,
      willTopic: json['willTopic'] as String? ?? '',
      willPayload: json['willPayload'] as String? ?? '',
      willFormat: PayloadFormat.values.firstWhere(
        (f) => f.name == json['willFormat'],
        orElse: () => PayloadFormat.text,
      ),
      willQos: MqttQosX.fromCode(json['willQos'] as int? ?? 0),
      willRetain: json['willRetain'] as bool? ?? false,
      reconnectEnabled: json['reconnectEnabled'] as bool? ?? false,
      maxAttempts: json['maxAttempts'] as int? ?? 8,
      baseDelaySeconds: json['baseDelaySeconds'] as int? ?? 1,
      maxDelaySeconds: json['maxDelaySeconds'] as int? ?? 30,
    );
  }

  MqttConnectOptions toConnectOptions() {
    MqttWill? will;
    if (willEnabled) {
      will = MqttWill(
        topic: willTopic,
        payload: encodePayload(willPayload, willFormat),
        qos: willQos,
        retain: willRetain,
      );
    }
    return MqttConnectOptions(
      keepAlivePeriod: Duration(seconds: keepAliveSeconds),
      protocol: protocol,
      useTls: transport.usesTls,
      useWebSocket: transport.usesWebSocket,
      webSocketPath: wsPath,
      caPem: transport.usesTls && caMode == CaMode.custom && caPem.trim().isNotEmpty
          ? caPem
          : null,
      username: username.trim().isEmpty ? null : username,
      password: password.isEmpty ? null : password,
      allowPlaintextCredentials: allowPlaintext,
      will: will,
      clientCertPem: transport.usesTls &&
              mtlsEnabled &&
              clientCertPem.trim().isNotEmpty
          ? clientCertPem
          : null,
      clientKeyPem: transport.usesTls &&
              mtlsEnabled &&
              clientKeyPem.trim().isNotEmpty
          ? clientKeyPem
          : null,
      cleanSession: cleanSession,
      reconnectPolicy: MqttReconnectPolicy(
        enabled: reconnectEnabled,
        maxAttempts: maxAttempts,
        baseDelay: Duration(seconds: baseDelaySeconds),
        maxDelay: Duration(seconds: maxDelaySeconds),
      ),
    );
  }

  static String randomClientId() {
    final n = Random().nextInt(0xFFFFFF).toRadixString(16).padLeft(6, '0');
    return 'rmqtt-$n';
  }

  static List<ConnectionProfile> presets() => [
        ConnectionProfile(
          id: 'p-tcp',
          name: 'Lab MQTT 3.1.1',
          host: 'broker.example.internal',
          port: 1883,
          clientId: 'lab-line1-01',
          protocol: MqttProtocol.v311,
          transport: TransportKind.tcp,
          keepAliveSeconds: 0,
        ),
        ConnectionProfile(
          id: 'p-tls',
          name: 'Lab MQTT 5 TLS',
          host: 'tls.example.internal',
          port: 8883,
          clientId: 'lab-v5-tls-02',
          protocol: MqttProtocol.v5,
          transport: TransportKind.tls,
          keepAliveSeconds: 5,
          caMode: CaMode.custom,
          caPem:
              '-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A...\n-----END CERTIFICATE-----',
        ),
        ConnectionProfile(
          id: 'p-wss',
          name: 'Gateway WSS + mTLS',
          host: 'gw.example.internal',
          port: 8084,
          clientId: 'gw-edge-03',
          protocol: MqttProtocol.v5,
          transport: TransportKind.wss,
          wsPath: '/mqtt',
          keepAliveSeconds: 15,
          mtlsEnabled: true,
          clientCertPem:
              '-----BEGIN CERTIFICATE-----\nMIICert...\n-----END CERTIFICATE-----',
          clientKeyPem:
              '-----BEGIN PRIVATE KEY-----\nMIIKey...\n-----END PRIVATE KEY-----',
          willEnabled: true,
          willTopic: 'edge/gw-03/status',
          willPayload: '{"online":false}',
          willFormat: PayloadFormat.json,
          willQos: MqttQos.atLeastOnce,
          willRetain: true,
          reconnectEnabled: true,
        ),
        ConnectionProfile(
          id: 'p-plain',
          name: '明文密码反例',
          host: '127.0.0.1',
          port: 1883,
          clientId: 'plain-auth-04',
          username: 'operator',
          password: 'demo-password',
          allowPlaintext: false,
        ),
        ConnectionProfile(
          id: 'p-uns',
          name: 'Unsupported 反例',
          host: 'broker.example.internal',
          port: 1883,
          clientId: 'v5-uns-05',
          protocol: MqttProtocol.v5,
          keepAliveSeconds: 3,
          cleanSession: false,
          willEnabled: true,
          willTopic: 'lab/will',
          willPayload: 'offline',
          willQos: MqttQos.exactlyOnce,
        ),
      ];
}

Uint8List encodePayload(String text, PayloadFormat format) {
  switch (format) {
    case PayloadFormat.json:
    case PayloadFormat.text:
      return Uint8List.fromList(utf8.encode(text));
    case PayloadFormat.hex:
      final cleaned = text.replaceAll(RegExp(r'\s+'), '');
      if (cleaned.isEmpty || cleaned.length.isOdd) {
        throw const FormatException('invalid hex');
      }
      final out = Uint8List(cleaned.length ~/ 2);
      for (var i = 0; i < out.length; i++) {
        out[i] = int.parse(cleaned.substring(i * 2, i * 2 + 2), radix: 16);
      }
      return out;
  }
}

String decodePayloadPreview(Uint8List bytes, PayloadFormat prefer) {
  switch (prefer) {
    case PayloadFormat.hex:
      return bytes
          .map((b) => b.toRadixString(16).padLeft(2, '0').toUpperCase())
          .join(' ');
    case PayloadFormat.json:
    case PayloadFormat.text:
      try {
        return utf8.decode(bytes);
      } catch (_) {
        return bytes
            .map((b) => b.toRadixString(16).padLeft(2, '0').toUpperCase())
            .join(' ');
      }
  }
}

int utf8ByteLength(String value) => utf8.encode(value).length;

bool isValidHex(String value) {
  final cleaned = value.replaceAll(RegExp(r'\s+'), '');
  return cleaned.isNotEmpty &&
      cleaned.length.isEven &&
      RegExp(r'^[0-9a-fA-F]+$').hasMatch(cleaned);
}

int hexByteLength(String value) {
  final cleaned = value.replaceAll(RegExp(r'\s+'), '');
  return cleaned.length ~/ 2;
}

String? prettyJsonOrNull(String raw) {
  try {
    final decoded = jsonDecode(raw);
    return const JsonEncoder.withIndent('  ').convert(decoded);
  } catch (_) {
    return null;
  }
}

bool isValidJson(String raw) {
  try {
    jsonDecode(raw);
    return true;
  } catch (_) {
    return false;
  }
}
