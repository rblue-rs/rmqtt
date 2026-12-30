import 'package:flutter/material.dart';
import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import '../models/connection_profile.dart';
import '../theme/app_theme.dart';
import '../validation/profile_validator.dart';
import 'app_scope.dart';
import 'ui_primitives.dart';

class PublishSheet extends StatefulWidget {
  const PublishSheet({super.key});

  static Future<void> show(BuildContext context) {
    return showModalBottomSheet<void>(
      context: context,
      isScrollControlled: true,
      useSafeArea: true,
      builder: (context) => const PublishSheet(),
    );
  }

  @override
  State<PublishSheet> createState() => _PublishSheetState();
}

class _PublishSheetState extends State<PublishSheet> {
  late final TextEditingController _topicCtrl;
  late final TextEditingController _payloadCtrl;
  late MqttQos _qos;
  late PayloadFormat _format;
  late bool _retain;
  var _ready = false;

  @override
  void didChangeDependencies() {
    super.didChangeDependencies();
    if (_ready) return;
    final app = AppScope.of(context);
    _topicCtrl = TextEditingController(text: app.publishTopic);
    _payloadCtrl = TextEditingController(text: app.publishPayload);
    _qos = app.publishQos;
    _format = app.publishFormat;
    _retain = app.publishRetain;
    _ready = true;
  }

  @override
  void dispose() {
    if (_ready) {
      _topicCtrl.dispose();
      _payloadCtrl.dispose();
    }
    super.dispose();
  }

  int _byteCount() {
    final text = _payloadCtrl.text;
    switch (_format) {
      case PayloadFormat.json:
      case PayloadFormat.text:
        return utf8ByteLength(text);
      case PayloadFormat.hex:
        if (!isValidHex(text)) return 0;
        return hexByteLength(text);
    }
  }

  void _syncToApp() {
    final app = AppScope.of(context);
    app.publishTopic = _topicCtrl.text;
    app.publishPayload = _payloadCtrl.text;
    app.publishQos = _qos;
    app.publishFormat = _format;
    app.publishRetain = _retain;
  }

  @override
  Widget build(BuildContext context) {
    if (!_ready) {
      return const SizedBox.shrink();
    }
    final bottom = MediaQuery.viewInsetsOf(context).bottom;
    final app = AppScope.of(context);
    final bytes = _byteCount();
    final overLimit = bytes > ProfileValidator.maxPublishBytes;
    final jsonValid =
        _format == PayloadFormat.json && isValidJson(_payloadCtrl.text);
    final jsonInvalid = _format == PayloadFormat.json &&
        _payloadCtrl.text.isNotEmpty &&
        !jsonValid;
    final scheme = Theme.of(context).colorScheme;
    return Padding(
      padding: EdgeInsets.only(bottom: bottom),
      child: SingleChildScrollView(
        padding: const EdgeInsets.fromLTRB(20, 16, 20, 24),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Row(
              children: [
                Text(
                  '发布消息',
                  style: Theme.of(context).textTheme.titleLarge?.copyWith(
                        fontWeight: FontWeight.w800,
                      ),
                ),
                const Spacer(),
                IconButton.filledTonal(
                  onPressed: () => Navigator.pop(context),
                  icon: const Icon(Icons.close_rounded),
                ),
              ],
            ),
            const SizedBox(height: 12),
            Text('Topic', style: Theme.of(context).textTheme.labelLarge),
            const SizedBox(height: 6),
            TextField(
              controller: _topicCtrl,
              decoration: const InputDecoration(hintText: 'topic/path'),
            ),
            if (app.topicHistory.isNotEmpty) ...[
              const SizedBox(height: 8),
              Wrap(
                spacing: 6,
                runSpacing: 6,
                children: [
                  for (final topic in app.topicHistory.take(6))
                    ActionChip(
                      label: Text(topic, overflow: TextOverflow.ellipsis),
                      onPressed: () {
                        setState(() => _topicCtrl.text = topic);
                      },
                    ),
                ],
              ),
            ],
            const SizedBox(height: 12),
            Row(
              children: [
                Expanded(
                  child: PillSegmentBar<MqttQos>(
                    values: MqttQos.values,
                    selected: _qos,
                    labelOf: (q) => '${q.code}',
                    onSelected: (q) => setState(() => _qos = q),
                  ),
                ),
                const SizedBox(width: 8),
                Expanded(
                  child: PillSegmentBar<PayloadFormat>(
                    values: PayloadFormat.values,
                    selected: _format,
                    labelOf: (f) {
                      switch (f) {
                        case PayloadFormat.json:
                          return 'JSON';
                        case PayloadFormat.text:
                          return 'Text';
                        case PayloadFormat.hex:
                          return 'Hex';
                      }
                    },
                    onSelected: (f) => setState(() => _format = f),
                  ),
                ),
              ],
            ),
            const SizedBox(height: 12),
            Row(
              children: [
                Text('Payload', style: Theme.of(context).textTheme.labelLarge),
                const SizedBox(width: 8),
                if (_format == PayloadFormat.json)
                  StatusPill(
                    label: jsonValid ? 'JSON 有效' : 'JSON 无效',
                    tone: jsonValid
                        ? StatusPillTone.tertiary
                        : StatusPillTone.warning,
                  ),
                const Spacer(),
                Text(
                  '$bytes / ${ProfileValidator.maxPublishBytes} B',
                  style: Theme.of(context).textTheme.labelMedium?.copyWith(
                        color: overLimit
                            ? scheme.error
                            : scheme.onSurfaceVariant,
                      ),
                ),
              ],
            ),
            const SizedBox(height: 6),
            TextField(
              controller: _payloadCtrl,
              maxLines: 8,
              onChanged: (_) => setState(() {}),
              style: const TextStyle(fontFamily: AppTheme.monoFamily),
              decoration: const InputDecoration(
                hintText: '{"cmd":"pause"}',
                alignLabelWithHint: true,
              ),
            ),
            const SizedBox(height: 12),
            Row(
              children: [
                Row(
                  children: [
                    const Text('Retain'),
                    Switch(
                      value: _retain,
                      onChanged: (v) => setState(() => _retain = v),
                    ),
                  ],
                ),
                const Spacer(),
                FilledButton.tonal(
                  onPressed: _format == PayloadFormat.json
                      ? () {
                          final pretty = prettyJsonOrNull(_payloadCtrl.text);
                          if (pretty != null) {
                            setState(() => _payloadCtrl.text = pretty);
                          } else {
                            app.showToast('无法格式化：非有效 JSON');
                          }
                        }
                      : null,
                  child: const Text('格式化 JSON'),
                ),
                const SizedBox(width: 8),
                FilledButton.icon(
                  onPressed: (overLimit || jsonInvalid)
                      ? null
                      : () async {
                          _syncToApp();
                          await app.publishFromComposer();
                          if (context.mounted) Navigator.pop(context);
                        },
                  icon: const Icon(Icons.send_rounded, size: 18),
                  label: const Text('发送'),
                ),
              ],
            ),
          ],
        ),
      ),
    );
  }
}
