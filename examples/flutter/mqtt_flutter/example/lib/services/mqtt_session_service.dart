import 'dart:async';
import 'dart:typed_data';

import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import '../models/connection_profile.dart';

typedef ClientFactory = MqttClient Function({
  required String server,
  required String clientId,
  required int port,
});

/// Thin wrapper around `rmqtt_flutter` lifecycle & streams.
class MqttSessionService {
  MqttSessionService({
    ClientFactory? clientFactory,
    this.ensureInitialized = MqttClient.ensureInitialized,
    this.shutdownRuntime = MqttClient.shutdownRuntime,
  }) : _clientFactory = clientFactory ??
            (({required server, required clientId, required port}) =>
                MqttClient(server: server, clientId: clientId, port: port));

  final ClientFactory _clientFactory;
  final Future<void> Function() ensureInitialized;
  final Future<void> Function() shutdownRuntime;

  MqttClient? _client;
  MqttOperation<MqttConnectionStatus>? _connectOp;
  final List<StreamSubscription<dynamic>> _subs = [];

  MqttClient? get client => _client;
  MqttConnectionState get connectionState =>
      _client?.connectionState ?? MqttConnectionState.disconnected;
  MqttConnectionStatus? get connectionStatus => _client?.connectionStatus;
  bool get hasClient => _client != null;

  Stream<MqttReceivedMessage>? get messages => _client?.messages;
  Stream<MqttClientEvent>? get events => _client?.events;
  Stream<MqttPublishUpdate>? get publishUpdates => _client?.publishUpdates;

  Future<void> initRuntime() => ensureInitialized();

  Future<MqttConnectionStatus> beginConnect(
    ConnectionProfile profile, {
    void Function(MqttClient client)? onClient,
  }) async {
    await closeQuietly();
    await ensureInitialized();
    final c = _clientFactory(
      server: profile.host.trim(),
      clientId: profile.clientId.trim(),
      port: profile.port,
    );
    _client = c;
    onClient?.call(c);
    final op = c.beginConnect(options: profile.toConnectOptions());
    _connectOp = op;
    try {
      final status = await op.future;
      return status;
    } finally {
      _connectOp = null;
    }
  }

  Future<void> cancelConnectWait() async {
    final op = _connectOp;
    if (op != null) await op.cancel();
  }

  Future<MqttSubscribeAck> subscribe(String topic, MqttQos qos) {
    final c = _requireClient();
    return c.subscribe(topic, qos: qos);
  }

  Future<MqttUnsubscribeAck> unsubscribe(String topic) {
    final c = _requireClient();
    return c.unsubscribe(topic);
  }

  MqttPublishTicket publish({
    required String topic,
    required Uint8List payload,
    MqttQos qos = MqttQos.atMostOnce,
    bool retain = false,
  }) {
    final c = _requireClient();
    return c.publishMessage(topic, payload, qos: qos, retain: retain);
  }

  Future<void> disconnect() {
    final c = _requireClient();
    return c.disconnect();
  }

  Future<MqttDrainResult> drainClose({required int timeoutMs}) {
    final c = _requireClient();
    return c.drainClose(timeout: Duration(milliseconds: timeoutMs));
  }

  Future<void> close() async {
    final c = _client;
    if (c == null) return;
    c.close();
  }

  Future<void> closeQuietly() async {
    await _cancelSubscriptions();
    final c = _client;
    _client = null;
    _connectOp = null;
    if (c == null) return;
    try {
      if (c.connectionState != MqttConnectionState.closed) {
        c.close();
      }
    } catch (_) {}
  }

  void attachListeners({
    required void Function(MqttReceivedMessage) onMessage,
    required void Function(MqttClientEvent) onEvent,
    required void Function(MqttPublishUpdate) onPublishUpdate,
  }) {
    final c = _client;
    if (c == null) return;
    _cancelSubscriptions();
    _subs.addAll([
      c.messages.listen(onMessage),
      c.events.listen(onEvent),
      c.publishUpdates.listen(onPublishUpdate),
    ]);
  }

  Future<void> _cancelSubscriptions() async {
    for (final s in _subs) {
      await s.cancel();
    }
    _subs.clear();
  }

  MqttClient _requireClient() {
    final c = _client;
    if (c == null) {
      throw const MqttException(3);
    }
    return c;
  }

  Future<void> dispose() async {
    await closeQuietly();
  }
}
