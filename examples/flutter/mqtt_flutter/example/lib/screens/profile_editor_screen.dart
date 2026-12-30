import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import '../models/connection_profile.dart';
import '../models/validation_issue.dart';
import '../theme/app_theme.dart';
import '../widgets/app_scope.dart';
import '../widgets/ui_primitives.dart';

class ProfileEditorScreen extends StatelessWidget {
  const ProfileEditorScreen({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final profile = app.editingProfile;
        if (profile == null) {
          return const Center(child: Text('无编辑中的档案'));
        }
        final issues = app.editorIssues;
        final extras = AppExtraColors.of(context);
        final unsupported = app.unsupportedCount;
        final blocked = issues.any((i) => i.blocksConnect);

        String? issueFor(String field) {
          final list = issues.where((i) => i.field == field);
          if (list.isEmpty) return null;
          return list.first.message;
        }

        Color? fieldFill(String field) {
          final hit = issues.any(
            (i) => i.field == field && i.kind == ValidationKind.unsupported,
          );
          if (!hit) return null;
          return extras.warningContainer.withValues(alpha: 0.45);
        }

        return Column(
          children: [
            SafeArea(
              bottom: false,
              child: Padding(
                padding: const EdgeInsets.fromLTRB(8, 4, 12, 0),
                child: Row(
                  children: [
                    IconButton.filledTonal(
                      onPressed: app.closeEditor,
                      icon: const Icon(Icons.arrow_back_rounded),
                    ),
                    const SizedBox(width: 8),
                    Expanded(
                      child: Text(
                        '编辑连接',
                        style: Theme.of(context).textTheme.titleLarge?.copyWith(
                              fontWeight: FontWeight.w800,
                            ),
                      ),
                    ),
                    FilledButton(
                      onPressed: () => app.saveEditing(),
                      child: const Text('保存'),
                    ),
                  ],
                ),
              ),
            ),
            if (unsupported > 0 || blocked)
              Material(
                color: extras.warningContainer,
                child: Padding(
                  padding:
                      const EdgeInsets.symmetric(horizontal: 16, vertical: 10),
                  child: Row(
                    children: [
                      Icon(Icons.warning_amber_rounded,
                          color: extras.onWarningContainer),
                      const SizedBox(width: 10),
                      Expanded(
                        child: Text(
                          unsupported > 0
                              ? '$unsupported 项不支持'
                              : issues.firstWhere((i) => i.blocksConnect).message,
                          style: Theme.of(context)
                              .textTheme
                              .bodyMedium
                              ?.copyWith(color: extras.onWarningContainer),
                        ),
                      ),
                      if (blocked)
                        FilledButton.tonal(
                          onPressed: null,
                          child: const Text('无法连接'),
                        ),
                    ],
                  ),
                ),
              ),
            Expanded(
              child: ListView(
                padding: const EdgeInsets.fromLTRB(16, 8, 16, 28),
                children: [
                  const SectionTitle('基本信息'),
                  _Field(
                    label: '名称',
                    initial: profile.name,
                    onChanged: (v) =>
                        app.updateEditing((p) => p..name = v),
                  ),
                  const SizedBox(height: 8),
                  _Field(
                    label: 'Host',
                    initial: profile.host,
                    error: issueFor('host'),
                    onChanged: (v) => app.updateEditing((p) => p..host = v),
                  ),
                  const SizedBox(height: 8),
                  _Field(
                    label: 'Port',
                    initial: '${profile.port}',
                    keyboard: TextInputType.number,
                    inputFormatters: [FilteringTextInputFormatter.digitsOnly],
                    onChanged: (v) {
                      final port = int.tryParse(v);
                      if (port != null) {
                        app.updateEditing((p) => p..port = port);
                      }
                    },
                  ),
                  const SizedBox(height: 8),
                  _Field(
                    label: 'Client ID',
                    initial: profile.clientId,
                    error: issueFor('clientId'),
                    onChanged: (v) =>
                        app.updateEditing((p) => p..clientId = v),
                  ),
                  const SectionTitle('协议与传输'),
                  PillSegmentBar<MqttProtocol>(
                    values: MqttProtocol.values,
                    selected: profile.protocol,
                    labelOf: (p) => p.shortLabel,
                    onSelected: (p) =>
                        app.updateEditing((f) => f..protocol = p),
                  ),
                  const SizedBox(height: 8),
                  PillSegmentBar<TransportKind>(
                    values: TransportKind.values,
                    selected: profile.transport,
                    labelOf: (t) => t.label,
                    onSelected: (t) => app.updateEditing((f) {
                      f.transport = t;
                      f.port = t.defaultPort;
                      return f;
                    }),
                  ),
                  if (profile.transport.usesWebSocket) ...[
                    const SizedBox(height: 8),
                    _Field(
                      label: 'WebSocket 路径',
                      initial: profile.wsPath,
                      error: issueFor('wsPath'),
                      fill: fieldFill('wsPath'),
                      onChanged: (v) =>
                          app.updateEditing((p) => p..wsPath = v),
                    ),
                  ],
                  const SectionTitle('会话'),
                  _Field(
                    label: 'Keepalive（秒）',
                    initial: '${profile.keepAliveSeconds}',
                    keyboard: TextInputType.number,
                    fill: fieldFill('keepAlive'),
                    error: issueFor('keepAlive'),
                    onChanged: (v) {
                      final n = int.tryParse(v);
                      if (n != null) {
                        app.updateEditing((p) => p..keepAliveSeconds = n);
                      }
                    },
                  ),
                  SwitchListTile(
                    contentPadding: EdgeInsets.zero,
                    title: const Text('Clean Session / Start'),
                    value: profile.cleanSession,
                    subtitle: issueFor('cleanSession') != null
                        ? Text(issueFor('cleanSession')!)
                        : null,
                    onChanged: (v) =>
                        app.updateEditing((p) => p..cleanSession = v),
                  ),
                  const SectionTitle('认证'),
                  _Field(
                    label: '用户名',
                    initial: profile.username,
                    onChanged: (v) =>
                        app.updateEditing((p) => p..username = v),
                  ),
                  const SizedBox(height: 8),
                  _Field(
                    label: '密码',
                    initial: profile.password,
                    obscure: true,
                    onChanged: (v) =>
                        app.updateEditing((p) => p..password = v),
                  ),
                  SwitchListTile(
                    contentPadding: EdgeInsets.zero,
                    title: const Text('允许明文密码'),
                    subtitle: issueFor('allowPlaintext') != null
                        ? Text(issueFor('allowPlaintext')!)
                        : null,
                    value: profile.allowPlaintext,
                    onChanged: (v) =>
                        app.updateEditing((p) => p..allowPlaintext = v),
                  ),
                  if (profile.transport.usesTls) ...[
                    const SectionTitle('TLS'),
                    PillSegmentBar<CaMode>(
                      values: CaMode.values,
                      selected: profile.caMode,
                      labelOf: (m) =>
                          m == CaMode.system ? '系统 CA' : '自定义 CA',
                      onSelected: (m) =>
                          app.updateEditing((p) => p..caMode = m),
                    ),
                    if (profile.caMode == CaMode.custom) ...[
                      const SizedBox(height: 8),
                      _Field(
                        label: 'CA PEM',
                        initial: profile.caPem,
                        maxLines: 4,
                        error: issueFor('caPem'),
                        onChanged: (v) =>
                            app.updateEditing((p) => p..caPem = v),
                      ),
                    ],
                    SwitchListTile(
                      contentPadding: EdgeInsets.zero,
                      title: const Text('mTLS'),
                      value: profile.mtlsEnabled,
                      onChanged: (v) =>
                          app.updateEditing((p) => p..mtlsEnabled = v),
                    ),
                    if (profile.mtlsEnabled) ...[
                      _Field(
                        label: '客户端证书 PEM',
                        initial: profile.clientCertPem,
                        maxLines: 3,
                        error: issueFor('mtls'),
                        onChanged: (v) =>
                            app.updateEditing((p) => p..clientCertPem = v),
                      ),
                      const SizedBox(height: 8),
                      _Field(
                        label: '私钥 PEM',
                        initial: profile.clientKeyPem,
                        maxLines: 3,
                        onChanged: (v) =>
                            app.updateEditing((p) => p..clientKeyPem = v),
                      ),
                    ],
                  ],
                  const SectionTitle('遗嘱（Will）'),
                  SwitchListTile(
                    contentPadding: EdgeInsets.zero,
                    title: const Text('启用 Will'),
                    value: profile.willEnabled,
                    onChanged: (v) =>
                        app.updateEditing((p) => p..willEnabled = v),
                  ),
                  if (profile.willEnabled) ...[
                    _Field(
                      label: 'Will Topic',
                      initial: profile.willTopic,
                      error: issueFor('willTopic'),
                      onChanged: (v) =>
                          app.updateEditing((p) => p..willTopic = v),
                    ),
                    const SizedBox(height: 8),
                    PillSegmentBar<MqttQos>(
                      values: MqttQos.values,
                      selected: profile.willQos,
                      labelOf: (q) => 'QoS ${q.code}',
                      onSelected: (q) =>
                          app.updateEditing((p) => p..willQos = q),
                    ),
                    if (issueFor('willQos') != null)
                      Padding(
                        padding: const EdgeInsets.only(top: 4),
                        child: Text(
                          issueFor('willQos')!,
                          style: TextStyle(color: extras.warning),
                        ),
                      ),
                    const SizedBox(height: 8),
                    _Field(
                      label: 'Will Payload',
                      initial: profile.willPayload,
                      maxLines: 3,
                      error: issueFor('willPayload'),
                      onChanged: (v) =>
                          app.updateEditing((p) => p..willPayload = v),
                    ),
                  ],
                  const SizedBox(height: 16),
                  Row(
                    children: [
                      FilledButton.tonal(
                        onPressed: blocked ? null : () => app.connect(),
                        child: const Text('连接'),
                      ),
                      const SizedBox(width: 8),
                      FilledButton(
                        onPressed: () => app.saveEditing(),
                        child: const Text('保存'),
                      ),
                    ],
                  ),
                ],
              ),
            ),
          ],
        );
      },
    );
  }
}

class _Field extends StatefulWidget {
  const _Field({
    required this.label,
    required this.initial,
    required this.onChanged,
    this.error,
    this.fill,
    this.keyboard,
    this.inputFormatters,
    this.maxLines = 1,
    this.obscure = false,
  });

  final String label;
  final String initial;
  final ValueChanged<String> onChanged;
  final String? error;
  final Color? fill;
  final TextInputType? keyboard;
  final List<TextInputFormatter>? inputFormatters;
  final int maxLines;
  final bool obscure;

  @override
  State<_Field> createState() => _FieldState();
}

class _FieldState extends State<_Field> {
  late final TextEditingController _ctrl;

  @override
  void initState() {
    super.initState();
    _ctrl = TextEditingController(text: widget.initial);
  }

  @override
  void didUpdateWidget(covariant _Field oldWidget) {
    super.didUpdateWidget(oldWidget);
    if (oldWidget.initial != widget.initial && _ctrl.text != widget.initial) {
      _ctrl.text = widget.initial;
    }
  }

  @override
  void dispose() {
    _ctrl.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return TextField(
      controller: _ctrl,
      obscureText: widget.obscure,
      maxLines: widget.maxLines,
      keyboardType: widget.keyboard,
      inputFormatters: widget.inputFormatters,
      onChanged: widget.onChanged,
      decoration: InputDecoration(
        labelText: widget.label,
        errorText: widget.error,
        fillColor: widget.fill,
      ),
    );
  }
}