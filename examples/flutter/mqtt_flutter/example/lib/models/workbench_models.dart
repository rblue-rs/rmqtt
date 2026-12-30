import 'dart:typed_data';

import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import 'connection_profile.dart';

enum MessageDirection { inbound, outbound }

enum WorkbenchTab { messages, subscriptions, tickets, diagnostics }

enum NavSection { workbench, profiles, settings }

enum ThemePreference { system, light, dark }

enum MessageFilter { all, inbound, outbound }

extension MessageDirectionX on MessageDirection {
  String get label {
    switch (this) {
      case MessageDirection.inbound:
        return 'IN';
      case MessageDirection.outbound:
        return 'OUT';
    }
  }
}

extension WorkbenchTabX on WorkbenchTab {
  String get label {
    switch (this) {
      case WorkbenchTab.messages:
        return '消息';
      case WorkbenchTab.subscriptions:
        return '订阅';
      case WorkbenchTab.tickets:
        return '票据';
      case WorkbenchTab.diagnostics:
        return '诊断';
    }
  }
}

extension NavSectionX on NavSection {
  String get label {
    switch (this) {
      case NavSection.workbench:
        return '工作台';
      case NavSection.profiles:
        return '档案';
      case NavSection.settings:
        return '设置';
    }
  }
}

class WorkbenchMessage {
  WorkbenchMessage({
    required this.id,
    required this.direction,
    required this.topic,
    required this.payload,
    required this.qos,
    required this.retain,
    required this.timestamp,
    this.formatHint = PayloadFormat.text,
  });

  final String id;
  final MessageDirection direction;
  final String topic;
  final Uint8List payload;
  final MqttQos qos;
  final bool retain;
  final DateTime timestamp;
  final PayloadFormat formatHint;

  int get byteLength => payload.length;

  String preview({PayloadFormat? format}) {
    final f = format ?? formatHint;
    return decodePayloadPreview(payload, f);
  }
}

class ActiveSubscription {
  ActiveSubscription({
    required this.topic,
    required this.requestedQos,
    required this.grantedQos,
    this.messageCount = 0,
  });

  final String topic;
  final MqttQos requestedQos;
  final MqttQos grantedQos;
  int messageCount;
}

enum TicketUiStage {
  queued,
  sent,
  pubrec,
  pubrel,
  acknowledged,
  failed,
}

class PublishTicketView {
  PublishTicketView({
    required this.operationId,
    required this.topic,
    required this.qos,
    required this.retain,
    required this.createdAt,
    this.packetId,
    this.stage = TicketUiStage.queued,
    this.errorCode,
  });

  final int operationId;
  final String topic;
  final MqttQos qos;
  final bool retain;
  final DateTime createdAt;
  int? packetId;
  TicketUiStage stage;
  int? errorCode;

  bool get isTerminal =>
      stage == TicketUiStage.acknowledged ||
      stage == TicketUiStage.failed ||
      (qos == MqttQos.atMostOnce && stage == TicketUiStage.sent);
}

class DiagnosticLog {
  DiagnosticLog({
    required this.id,
    required this.timestamp,
    required this.badge,
    required this.message,
    this.errorCode,
  });

  final String id;
  final DateTime timestamp;
  final String badge;
  final String message;
  final int? errorCode;
}

class AppSettings {
  AppSettings({
    this.theme = ThemePreference.system,
    this.memoryOnly = false,
    this.defaultPayloadView = PayloadFormat.json,
    this.showAdvancedCodes = true,
  });

  ThemePreference theme;
  bool memoryOnly;
  PayloadFormat defaultPayloadView;
  bool showAdvancedCodes;

  Map<String, dynamic> toJson() => {
        'theme': theme.name,
        'memoryOnly': memoryOnly,
        'defaultPayloadView': defaultPayloadView.name,
        'showAdvancedCodes': showAdvancedCodes,
      };

  factory AppSettings.fromJson(Map<String, dynamic> json) {
    return AppSettings(
      theme: ThemePreference.values.firstWhere(
        (t) => t.name == json['theme'],
        orElse: () => ThemePreference.system,
      ),
      memoryOnly: json['memoryOnly'] as bool? ?? false,
      defaultPayloadView: PayloadFormat.values.firstWhere(
        (f) => f.name == json['defaultPayloadView'],
        orElse: () => PayloadFormat.json,
      ),
      showAdvancedCodes: json['showAdvancedCodes'] as bool? ?? true,
    );
  }
}

class ErrorCatalog {
  static const Map<int, ({String name, String message})> entries = {
    1: (name: 'InvalidArgument', message: '参数不合法（长度、路径或选项范围错误）'),
    2: (name: 'NotInitialized', message: '运行时未初始化'),
    3: (name: 'Closed', message: '客户端已关闭，请重新打开'),
    4: (name: 'Busy', message: '当前状态不允许该操作'),
    5: (name: 'QueueFull', message: '队列或订阅配额已满（上限 128 主题 / 262144 B）'),
    6: (name: 'Unsupported', message: '当前协议/参数组合不受支持'),
    7: (name: 'Network', message: '网络连接失败'),
    8: (name: 'Refused', message: 'Broker 拒绝（CONNACK / 否定 ACK）'),
    9: (name: 'BufferTooSmall', message: '内部缓冲不足'),
    10: (name: 'Empty', message: '空结果'),
    11: (name: 'Internal', message: '内部错误'),
    12: (name: 'Overflow', message: '入站积压溢出'),
    13: (name: 'Timeout', message: '原生操作超时'),
    14: (name: 'Tls', message: 'TLS 握手失败（检查端口是否启用 TLS）'),
    15: (name: 'CertificateUntrusted', message: '证书链不受信任（检查 CA 配置）'),
    16: (name: 'HostnameMismatch', message: '证书主机名与 Host 不匹配'),
    17: (name: 'CertificateExpired', message: '证书已过期或尚未生效'),
    18: (
      name: 'PlaintextCredentials',
      message: '明文传输密码未开启 allowPlaintextCredentials'
    ),
    19: (name: 'BadCredentials', message: '用户名、密码或权限被拒绝'),
    20: (name: 'InvalidClientCertificate', message: '客户端证书或私钥 PEM 无法解析'),
    21: (name: 'CertificateKeyMismatch', message: '客户端证书与私钥不匹配'),
  };

  static String label(int code) {
    final e = entries[code];
    if (e == null) return '未知错误 ($code)';
    return '${e.name} · ${e.message}';
  }

  static String nameOf(int code) => entries[code]?.name ?? 'Error';
  static String messageOf(int code) =>
      entries[code]?.message ?? '操作失败';
}

extension ConnectionStateLabel on MqttConnectionState {
  String get zhLabel {
    switch (this) {
      case MqttConnectionState.disconnected:
        return '未连接';
      case MqttConnectionState.connecting:
        return '连接中';
      case MqttConnectionState.connected:
        return '已连接';
      case MqttConnectionState.reconnecting:
        return '重连中';
      case MqttConnectionState.disconnecting:
        return '断开中';
      case MqttConnectionState.draining:
        return '排空中';
      case MqttConnectionState.closed:
        return '已关闭';
    }
  }
}
