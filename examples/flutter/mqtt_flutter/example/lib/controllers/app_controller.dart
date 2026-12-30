import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'package:flutter/foundation.dart';
import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import '../models/connection_profile.dart';
import '../models/validation_issue.dart';
import '../models/workbench_models.dart';
import '../services/mqtt_session_service.dart';
import '../services/profile_store.dart';
import '../validation/profile_validator.dart';

class AppController extends ChangeNotifier {
  AppController({
    ProfileStore? store,
    MqttSessionService? session,
    ProfileValidator validator = const ProfileValidator(),
  })  : _store = store ?? ProfileStore(),
        _session = session ?? MqttSessionService(),
        _validator = validator;

  final ProfileStore _store;
  final MqttSessionService _session;
  final ProfileValidator _validator;

  bool ready = false;
  String? toast;
  String? bannerMessage;
  int? bannerCode;
  bool bannerUnsupported = false;

  List<ConnectionProfile> profiles = [];
  String? activeProfileId;
  ConnectionProfile? editingProfile;
  AppSettings settings = AppSettings();

  NavSection nav = NavSection.workbench;
  WorkbenchTab workbenchTab = WorkbenchTab.messages;
  bool editingOpen = false;

  MqttConnectionState connectionState = MqttConnectionState.disconnected;
  bool? sessionPresent;
  MqttDrainResult? lastDrainResult;
  int? reconnectAttempt;

  final List<WorkbenchMessage> messages = [];
  final List<ActiveSubscription> subscriptions = [];
  final List<PublishTicketView> tickets = [];
  final List<DiagnosticLog> logs = [];
  final List<String> topicHistory = [];

  MessageFilter messageFilter = MessageFilter.all;
  String topicFilter = '';
  bool messagesPaused = false;

  String quickPublishTopic = 'factory/line-1/cmd';
  MqttQos quickPublishQos = MqttQos.atLeastOnce;

  String publishTopic = 'factory/line-1/cmd';
  String publishPayload = '{"cmd":"pause","line":1}';
  PayloadFormat publishFormat = PayloadFormat.json;
  MqttQos publishQos = MqttQos.atLeastOnce;
  bool publishRetain = false;

  static const int maxMessages = 200;
  static const int maxLogs = 80;

  ConnectionProfile get activeProfile {
    final id = activeProfileId;
    return profiles.firstWhere(
      (p) => p.id == id,
      orElse: () => profiles.isNotEmpty
          ? profiles.first
          : ConnectionProfile.presets().first,
    );
  }

  List<ValidationIssue> validateProfile([ConnectionProfile? profile]) =>
      _validator.validate(profile ?? activeProfile);

  List<ValidationIssue> get editorIssues =>
      _validator.validate(editingProfile ?? activeProfile);

  int get unsupportedCount =>
      _validator.unsupportedOnly(editorIssues).length;

  bool get canConnectActive {
    final issues = validateProfile();
    if (_validator.hasBlocker(issues)) return false;
    // plaintext password warn still blocks via native 18 unless allowed —
    // warn does not block UI connect attempt intentionally (matches prototype).
    return connectionState == MqttConnectionState.disconnected ||
        connectionState == MqttConnectionState.closed;
  }

  int get subscriptionByteUsage =>
      subscriptions.fold(0, (sum, s) => sum + utf8ByteLength(s.topic));

  List<WorkbenchMessage> get filteredMessages {
    return messages.where((m) {
      switch (messageFilter) {
        case MessageFilter.all:
          break;
        case MessageFilter.inbound:
          if (m.direction != MessageDirection.inbound) return false;
        case MessageFilter.outbound:
          if (m.direction != MessageDirection.outbound) return false;
      }
      if (topicFilter.trim().isEmpty) return true;
      return _topicMatches(topicFilter.trim(), m.topic);
    }).toList();
  }

  Future<void> bootstrap() async {
    final loaded = await _store.load();
    profiles = loaded.profiles;
    activeProfileId = loaded.activeId;
    settings = loaded.settings;
    _store.memoryOnly = settings.memoryOnly;
    ready = true;
    _addLog('event', 'Ready', '档案已加载 · ${profiles.length} 个');
    notifyListeners();
    try {
      await _session.initRuntime();
      _addLog('event', 'Runtime', 'ensureInitialized 完成');
    } catch (e) {
      _handleError(e, fallback: '运行时初始化失败');
    }
    notifyListeners();
  }

  Future<void> persist() async {
    await _store.save(
      profiles: profiles,
      activeId: activeProfileId,
      settings: settings,
    );
  }

  void setNav(NavSection section) {
    nav = section;
    editingOpen = false;
    notifyListeners();
  }

  void setWorkbenchTab(WorkbenchTab tab) {
    workbenchTab = tab;
    notifyListeners();
  }

  void selectProfile(String id, {bool openWorkbench = false}) {
    if (activeProfileId == id) {
      if (openWorkbench) {
        nav = NavSection.workbench;
        notifyListeners();
      }
      return;
    }
    if (_isSessionBusy) {
      showToast('请先断开当前会话再切换档案');
      return;
    }
    activeProfileId = id;
    if (openWorkbench) nav = NavSection.workbench;
    persist();
    notifyListeners();
  }

  void openEditor([ConnectionProfile? profile]) {
    editingProfile = (profile ?? activeProfile).copyWith();
    editingOpen = true;
    nav = NavSection.profiles;
    notifyListeners();
  }

  void closeEditor() {
    editingOpen = false;
    editingProfile = null;
    notifyListeners();
  }

  void updateEditing(ConnectionProfile Function(ConnectionProfile) mut) {
    final current = editingProfile;
    if (current == null) return;
    editingProfile = mut(current);
    notifyListeners();
  }

  Future<void> saveEditing({bool andClose = true}) async {
    final form = editingProfile;
    if (form == null) return;
    final idx = profiles.indexWhere((p) => p.id == form.id);
    if (idx >= 0) {
      profiles[idx] = form.copyWith();
    } else {
      profiles.add(form.copyWith());
    }
    activeProfileId = form.id;
    if (andClose) {
      editingOpen = false;
      editingProfile = null;
    }
    await persist();
    showToast('已保存档案');
  }

  Future<void> createProfile() async {
    final p = ConnectionProfile(
      id: 'p-${Random().nextInt(1 << 24).toRadixString(16)}',
      name: '新建连接',
      host: 'broker.example.internal',
      port: 1883,
      clientId: ConnectionProfile.randomClientId(),
    );
    profiles.add(p);
    activeProfileId = p.id;
    await persist();
    openEditor(p);
  }

  Future<void> deleteProfile(String id) async {
    if (profiles.length <= 1) {
      showToast('至少保留一个档案');
      return;
    }
    if (activeProfileId == id && _isSessionBusy) {
      showToast('请先断开当前会话');
      return;
    }
    profiles.removeWhere((p) => p.id == id);
    if (activeProfileId == id) {
      activeProfileId = profiles.first.id;
    }
    await persist();
    notifyListeners();
  }

  Future<void> connect({ConnectionProfile? profile}) async {
    clearBanner();
    final p = profile ??
        (editingOpen && editingProfile != null
            ? editingProfile!
            : activeProfile);
    final issues = validateProfile(p);
    if (_validator.hasBlocker(issues)) {
      final first = issues.firstWhere((i) => i.blocksConnect);
      setBanner(first.code, first.message,
          unsupported: first.kind == ValidationKind.unsupported);
      notifyListeners();
      return;
    }

    if (editingOpen) {
      await saveEditing(andClose: true);
    }
    nav = NavSection.workbench;
    connectionState = MqttConnectionState.connecting;
    sessionPresent = null;
    notifyListeners();
    _addLog(
      'event',
      'beginConnect',
      '${p.host}:${p.port} (${p.protocol.shortLabel} ${p.transport.label})',
    );

    try {
      final status = await _session.beginConnect(
        p,
        onClient: (_) {
          _session.attachListeners(
            onMessage: _onMessage,
            onEvent: _onEvent,
            onPublishUpdate: _onPublishUpdate,
          );
        },
      );
      connectionState = MqttConnectionState.connected;
      sessionPresent = status.sessionPresent;
      _addLog('event', 'Connected', 'sessionPresent=$sessionPresent');
      notifyListeners();
    } on MqttOperationCancelled {
      connectionState = MqttConnectionState.disconnected;
      setBanner(null, '已取消本地连接等待（不撤回已发报文）', info: true);
      _addLog('event', 'Cancelled', '连接等待已取消');
      notifyListeners();
    } catch (e) {
      connectionState = MqttConnectionState.disconnected;
      _handleError(e);
      notifyListeners();
    }
  }

  Future<void> cancelConnect() async {
    await _session.cancelConnectWait();
  }

  Future<void> disconnect() async {
    clearBanner();
    try {
      connectionState = MqttConnectionState.disconnecting;
      notifyListeners();
      await _session.disconnect();
      connectionState = MqttConnectionState.disconnected;
      sessionPresent = null;
      _addLog('event', 'Disconnected', '已断开');
      notifyListeners();
    } catch (e) {
      _handleError(e);
      notifyListeners();
    }
  }

  Future<void> drainClose({int timeoutMs = 5000}) async {
    clearBanner();
    if (timeoutMs < 1 || timeoutMs > 300000) {
      setBanner(1, '排空超时须为 1–300000 整毫秒');
      notifyListeners();
      return;
    }
    try {
      connectionState = MqttConnectionState.draining;
      notifyListeners();
      final result = await _session.drainClose(timeoutMs: timeoutMs);
      lastDrainResult = result;
      connectionState = MqttConnectionState.closed;
      _addLog('event', 'Closed', 'MqttDrainResult.${result.name}');
      notifyListeners();
    } catch (e) {
      _handleError(e);
      notifyListeners();
    }
  }

  Future<void> forceClose() async {
    try {
      await _session.close();
      connectionState = MqttConnectionState.closed;
      lastDrainResult = MqttDrainResult.forced;
      _addLog('event', 'Closed', 'MqttDrainResult.forced');
      notifyListeners();
    } catch (e) {
      _handleError(e);
      notifyListeners();
    }
  }

  Future<void> subscribe(String topic, MqttQos qos) async {
    final t = topic.trim();
    if (t.isEmpty) {
      showToast('Topic 过滤器不能为空');
      return;
    }
    if (subscriptions.length >= ProfileValidator.maxSubscriptionKeys ||
        subscriptionByteUsage + utf8ByteLength(t) >
            ProfileValidator.maxSubscriptionBytes) {
      setBanner(5, ErrorCatalog.messageOf(5));
      notifyListeners();
      return;
    }
    try {
      final ack = await _session.subscribe(t, qos);
      final existing = subscriptions.indexWhere((s) => s.topic == t);
      final entry = ActiveSubscription(
        topic: t,
        requestedQos: qos,
        grantedQos: ack.qos,
      );
      if (existing >= 0) {
        subscriptions[existing] = entry;
      } else {
        subscriptions.add(entry);
      }
      _addLog('event', 'SUBACK', '$t · QoS ${qos.code}→${ack.qos.code}');
      notifyListeners();
    } catch (e) {
      _handleError(e);
      notifyListeners();
    }
  }

  Future<void> unsubscribe(String topic) async {
    try {
      await _session.unsubscribe(topic);
      subscriptions.removeWhere((s) => s.topic == topic);
      _addLog('event', 'UNSUBACK', '$topic（broker 仍可能已订阅）');
      notifyListeners();
    } catch (e) {
      _handleError(e);
      notifyListeners();
    }
  }

  Future<void> publishFromComposer() async {
    try {
      final bytes = _encodePublishPayload();
      if (bytes.length > ProfileValidator.maxPublishBytes) {
        setBanner(1, 'Publish 载荷上限 65536 B');
        notifyListeners();
        return;
      }
      final ticket = _session.publish(
        topic: publishTopic.trim(),
        payload: bytes,
        qos: publishQos,
        retain: publishRetain,
      );
      _rememberTopic(publishTopic.trim());
      _appendOutbound(publishTopic.trim(), bytes, publishQos, publishRetain);
      tickets.insert(
        0,
        PublishTicketView(
          operationId: ticket.operationId,
          topic: publishTopic.trim(),
          qos: publishQos,
          retain: publishRetain,
          createdAt: DateTime.now(),
        ),
      );
      _watchTicket(ticket);
      notifyListeners();
    } catch (e) {
      _handleError(e);
      notifyListeners();
    }
  }

  void loadMessageIntoPublisher(WorkbenchMessage message) {
    publishTopic = message.topic;
    publishFormat = message.formatHint;
    publishPayload = message.preview();
    publishQos = message.qos;
    publishRetain = message.retain;
    workbenchTab = WorkbenchTab.messages;
    notifyListeners();
  }

  void clearMessages() {
    messages.clear();
    notifyListeners();
  }

  void setMessageFilter(MessageFilter filter) {
    messageFilter = filter;
    notifyListeners();
  }

  void setTopicFilter(String value) {
    topicFilter = value;
    notifyListeners();
  }

  void togglePauseMessages() {
    messagesPaused = !messagesPaused;
    notifyListeners();
  }

  void setTheme(ThemePreference pref) {
    settings.theme = pref;
    persist();
    notifyListeners();
  }

  void setMemoryOnly(bool value) {
    settings.memoryOnly = value;
    _store.memoryOnly = value;
    persist();
    notifyListeners();
  }

  Future<void> resetDemoData() async {
    await _session.closeQuietly();
    connectionState = MqttConnectionState.disconnected;
    sessionPresent = null;
    messages.clear();
    subscriptions.clear();
    tickets.clear();
    await _store.clear();
    profiles = ConnectionProfile.presets();
    activeProfileId = profiles.first.id;
    settings = AppSettings();
    await persist();
    showToast('已重置演示数据');
  }

  Future<void> shutdownRuntime() async {
    try {
      await _session.closeQuietly();
      await _session.shutdownRuntime();
      connectionState = MqttConnectionState.closed;
      _addLog('event', 'Runtime', 'shutdownRuntime 完成');
      notifyListeners();
    } catch (e) {
      _handleError(e);
      notifyListeners();
    }
  }

  String redactedDiagnosticSummary() {
    final p = activeProfile;
    final host = p.host.replaceAll(RegExp(r'[A-Za-z0-9]'), '•');
    return [
      'rmqtt_flutter demo',
      'state=${connectionState.name}',
      'protocol=${p.protocol.shortLabel}',
      'transport=${p.transport.label}',
      'host=$host:${p.port}',
      'sessionPresent=$sessionPresent',
      if (bannerCode != null) 'lastError=$bannerCode',
      'subs=${subscriptions.length}',
      'tickets=${tickets.where((t) => !t.isTerminal).length} in-flight',
    ].join('\n');
  }

  void showToast(String message) {
    toast = message;
    notifyListeners();
    Future<void>.delayed(const Duration(milliseconds: 2200), () {
      if (toast == message) {
        toast = null;
        notifyListeners();
      }
    });
  }

  void setBanner(int? code, String message,
      {bool unsupported = false, bool info = false}) {
    bannerCode = code;
    bannerMessage = message;
    bannerUnsupported = unsupported;
  }

  void clearBanner() {
    bannerCode = null;
    bannerMessage = null;
    bannerUnsupported = false;
  }

  bool get _isSessionBusy =>
      connectionState == MqttConnectionState.connecting ||
      connectionState == MqttConnectionState.connected ||
      connectionState == MqttConnectionState.reconnecting ||
      connectionState == MqttConnectionState.disconnecting ||
      connectionState == MqttConnectionState.draining;

  void _onMessage(MqttReceivedMessage msg) {
    if (messagesPaused) return;
    final format = _guessFormat(msg.payload);
    messages.insert(
      0,
      WorkbenchMessage(
        id: 'm-${DateTime.now().microsecondsSinceEpoch}',
        direction: MessageDirection.inbound,
        topic: msg.topic,
        payload: Uint8List.fromList(msg.payload),
        qos: msg.qos,
        retain: false,
        timestamp: DateTime.now(),
        formatHint: format,
      ),
    );
    if (messages.length > maxMessages) {
      messages.removeRange(maxMessages, messages.length);
    }
    for (final sub in subscriptions) {
      if (_topicMatches(sub.topic, msg.topic)) {
        sub.messageCount += 1;
      }
    }
    notifyListeners();
  }

  void _onEvent(MqttClientEvent event) {
    connectionState = event.state;
    if (event.status != null) {
      sessionPresent = event.status!.sessionPresent;
    }
    if (event.error != null) {
      setBanner(event.error!.code, ErrorCatalog.messageOf(event.error!.code),
          unsupported: event.error!.code == 6);
      _addLog('error', 'Err ${event.error!.code}',
          ErrorCatalog.label(event.error!.code),
          errorCode: event.error!.code);
    } else {
      _addLog('event', event.kind.name, connectionState.zhLabel);
    }
    if (event.kind == MqttClientEventKind.reconnecting) {
      reconnectAttempt = (reconnectAttempt ?? 0) + 1;
    }
    if (event.kind == MqttClientEventKind.reconnected) {
      reconnectAttempt = null;
    }
    notifyListeners();
  }

  void _onPublishUpdate(MqttPublishUpdate update) {
    final ticket = tickets.cast<PublishTicketView?>().firstWhere(
          (t) => t?.operationId == update.operationId,
          orElse: () => null,
        );
    if (ticket == null) return;
    ticket.packetId = update.packetId ?? ticket.packetId;
    switch (update.stage) {
      case MqttPublishStage.queued:
        ticket.stage = TicketUiStage.queued;
      case MqttPublishStage.sent:
        ticket.stage = TicketUiStage.sent;
      case MqttPublishStage.acknowledged:
        ticket.stage = TicketUiStage.acknowledged;
    }
    notifyListeners();
  }

  void _watchTicket(MqttPublishTicket ticket) {
    unawaited(() async {
      try {
        await ticket.whenQueued;
        _setTicketStage(ticket.operationId, TicketUiStage.queued);
        await ticket.whenSent;
        _setTicketStage(ticket.operationId, TicketUiStage.sent);
        final ack = ticket.whenAcknowledged;
        if (ack != null) {
          // QoS 2 intermediate handshake is not separately exposed by the
          // public stage enum; keep amber mid-state until PUBCOMP.
          if (ticket.qos == MqttQos.exactlyOnce) {
            _setTicketStage(ticket.operationId, TicketUiStage.pubrec);
          }
          await ack;
          _setTicketStage(ticket.operationId, TicketUiStage.acknowledged);
        }
      } catch (e) {
        final view = tickets.cast<PublishTicketView?>().firstWhere(
              (t) => t?.operationId == ticket.operationId,
              orElse: () => null,
            );
        if (view != null) {
          view.stage = TicketUiStage.failed;
          if (e is MqttException) view.errorCode = e.code;
        }
        notifyListeners();
      }
    }());
  }

  void _setTicketStage(int opId, TicketUiStage stage) {
    final view = tickets.cast<PublishTicketView?>().firstWhere(
          (t) => t?.operationId == opId,
          orElse: () => null,
        );
    if (view == null) return;
    view.stage = stage;
    notifyListeners();
  }

  void _appendOutbound(
    String topic,
    Uint8List bytes,
    MqttQos qos,
    bool retain,
  ) {
    messages.insert(
      0,
      WorkbenchMessage(
        id: 'm-${DateTime.now().microsecondsSinceEpoch}',
        direction: MessageDirection.outbound,
        topic: topic,
        payload: bytes,
        qos: qos,
        retain: retain,
        timestamp: DateTime.now(),
        formatHint: publishFormat,
      ),
    );
  }

  Uint8List _encodePublishPayload() {
    switch (publishFormat) {
      case PayloadFormat.json:
        if (!isValidJson(publishPayload)) {
          throw const MqttException(1);
        }
        return encodePayload(publishPayload, PayloadFormat.json);
      case PayloadFormat.text:
        return encodePayload(publishPayload, PayloadFormat.text);
      case PayloadFormat.hex:
        if (!isValidHex(publishPayload)) {
          throw const MqttException(1);
        }
        return encodePayload(publishPayload, PayloadFormat.hex);
    }
  }

  void _rememberTopic(String topic) {
    if (topic.isEmpty) return;
    topicHistory.remove(topic);
    topicHistory.insert(0, topic);
    if (topicHistory.length > 12) {
      topicHistory.removeRange(12, topicHistory.length);
    }
  }

  PayloadFormat _guessFormat(Uint8List bytes) {
    try {
      final text = utf8.decode(bytes);
      if (isValidJson(text)) return PayloadFormat.json;
      return PayloadFormat.text;
    } catch (_) {
      return PayloadFormat.hex;
    }
  }

  void _handleError(Object e, {String? fallback}) {
    if (e is MqttException) {
      setBanner(e.code, ErrorCatalog.messageOf(e.code),
          unsupported: e.code == 6);
      _addLog('error', 'Err ${e.code}', ErrorCatalog.label(e.code),
          errorCode: e.code);
      return;
    }
    if (e is TimeoutException) {
      setBanner(13, ErrorCatalog.messageOf(13));
      _addLog('error', 'Err 13', ErrorCatalog.label(13), errorCode: 13);
      return;
    }
    if (e is MqttOperationCancelled) {
      setBanner(null, '已取消本地等待（不撤回已发报文）', info: true);
      return;
    }
    setBanner(11, fallback ?? e.toString());
    _addLog('error', 'Error', fallback ?? e.toString());
  }

  void _addLog(String kind, String badge, String message, {int? errorCode}) {
    logs.insert(
      0,
      DiagnosticLog(
        id: 'l-${DateTime.now().microsecondsSinceEpoch}',
        timestamp: DateTime.now(),
        badge: badge,
        message: message,
        errorCode: errorCode,
      ),
    );
    if (logs.length > maxLogs) {
      logs.removeRange(maxLogs, logs.length);
    }
  }

  bool _topicMatches(String filter, String topic) {
    if (filter.isEmpty) return true;
    if (filter.contains('+') || filter.contains('#')) {
      final fParts = filter.split('/');
      final tParts = topic.split('/');
      for (var i = 0; i < fParts.length; i++) {
        if (fParts[i] == '#') return true;
        if (i >= tParts.length) return false;
        if (fParts[i] != '+' && fParts[i] != tParts[i]) return false;
      }
      return fParts.length == tParts.length;
    }
    return topic.toLowerCase().contains(filter.toLowerCase());
  }

  @override
  void dispose() {
    unawaited(_session.dispose());
    super.dispose();
  }
}
