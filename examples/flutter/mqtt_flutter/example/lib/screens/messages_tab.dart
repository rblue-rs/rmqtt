import 'package:flutter/material.dart';
import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import '../models/connection_profile.dart';
import '../models/workbench_models.dart';
import '../theme/app_colors.dart';
import '../widgets/app_scope.dart';
import '../widgets/message_detail_sheet.dart';
import '../widgets/publish_sheet.dart';
import '../widgets/ui_primitives.dart';

class MessagesTab extends StatelessWidget {
  const MessagesTab({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final list = app.filteredMessages;
        return Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Padding(
              padding: const EdgeInsets.fromLTRB(12, 8, 12, 0),
              child: Row(
                children: [
                  Expanded(
                    child: PillSegmentBar<MessageFilter>(
                      values: MessageFilter.values,
                      selected: app.messageFilter,
                      labelOf: (f) {
                        switch (f) {
                          case MessageFilter.all:
                            return '全部';
                          case MessageFilter.inbound:
                            return 'IN';
                          case MessageFilter.outbound:
                            return 'OUT';
                        }
                      },
                      onSelected: app.setMessageFilter,
                    ),
                  ),
                ],
              ),
            ),
            Padding(
              padding: const EdgeInsets.fromLTRB(12, 10, 12, 0),
              child: Row(
                children: [
                  Expanded(
                    child: TextField(
                      decoration: const InputDecoration(
                        hintText: '按 Topic 筛选 (+/#)',
                        prefixIcon: Icon(Icons.search_rounded),
                      ),
                      onChanged: app.setTopicFilter,
                    ),
                  ),
                  const SizedBox(width: 8),
                  IconButton.filledTonal(
                    tooltip: app.messagesPaused ? '恢复' : '暂停',
                    onPressed: app.togglePauseMessages,
                    icon: Icon(
                      app.messagesPaused
                          ? Icons.play_arrow_rounded
                          : Icons.pause_rounded,
                    ),
                  ),
                  IconButton.filledTonal(
                    tooltip: '清空',
                    onPressed: list.isEmpty ? null : app.clearMessages,
                    icon: const Icon(Icons.delete_sweep_rounded),
                  ),
                ],
              ),
            ),
            if (app.messagesPaused)
              Padding(
                padding: const EdgeInsets.all(12),
                child: const StatusPill(
                  label: '已暂停捕获',
                  tone: StatusPillTone.warning,
                ),
              ),
            Expanded(
              child: list.isEmpty
                  ? Center(
                      child: Column(
                        mainAxisSize: MainAxisSize.min,
                        children: [
                          Text(
                            '暂无消息',
                            style: Theme.of(context)
                                .textTheme
                                .bodyLarge
                                ?.copyWith(
                                  color: Theme.of(context)
                                      .colorScheme
                                      .onSurfaceVariant,
                                ),
                          ),
                          const SizedBox(height: 12),
                          FilledButton(
                            onPressed: () => PublishSheet.show(context),
                            child: const Text('发布消息'),
                          ),
                        ],
                      ),
                    )
                  : ListView.builder(
                      padding: const EdgeInsets.fromLTRB(12, 8, 12, 96),
                      itemCount: list.length,
                      itemBuilder: (context, index) {
                        final msg = list[index];
                        return Padding(
                          padding: const EdgeInsets.only(bottom: 8),
                          child: _MessageCard(
                            message: msg,
                            onTap: () => MessageDetailSheet.show(context, msg),
                          ),
                        );
                      },
                    ),
            ),
            const _QuickPublishBar(),
          ],
        );
      },
    );
  }
}

class _QuickPublishBar extends StatefulWidget {
  const _QuickPublishBar();

  @override
  State<_QuickPublishBar> createState() => _QuickPublishBarState();
}

class _QuickPublishBarState extends State<_QuickPublishBar> {
  TextEditingController? _ctrl;

  @override
  void dispose() {
    _ctrl?.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final app = AppScope.of(context);
    _ctrl ??= TextEditingController(text: app.quickPublishTopic);
    if (_ctrl!.text != app.quickPublishTopic &&
        !FocusScope.of(context).hasFocus) {
      _ctrl!.text = app.quickPublishTopic;
    }
    final scheme = Theme.of(context).colorScheme;
    return Material(
      color: scheme.surfaceContainerLowest,
      elevation: 4,
      shadowColor: Colors.black26,
      child: SafeArea(
        top: false,
        child: Padding(
          padding: const EdgeInsets.fromLTRB(12, 10, 12, 10),
          child: Row(
            children: [
              Expanded(
                child: Material(
                  color: scheme.surfaceContainerHigh,
                  borderRadius:
                      BorderRadius.circular(AppColors.radiusInput),
                  child: Padding(
                    padding: const EdgeInsets.symmetric(horizontal: 12),
                    child: TextField(
                      controller: _ctrl,
                      decoration: const InputDecoration(
                        hintText: '快速 Topic',
                        border: InputBorder.none,
                        enabledBorder: InputBorder.none,
                        focusedBorder: InputBorder.none,
                      ),
                      onChanged: (v) => app.quickPublishTopic = v,
                    ),
                  ),
                ),
              ),
              const SizedBox(width: 8),
              PopupMenuButton<MqttQos>(
                initialValue: app.quickPublishQos,
                onSelected: (q) {
                  app.quickPublishQos = q;
                  setState(() {});
                },
                itemBuilder: (context) => [
                  for (final q in MqttQos.values)
                    PopupMenuItem(
                      value: q,
                      child: Text('QoS ${q.code}'),
                    ),
                ],
                child: Padding(
                  padding: const EdgeInsets.symmetric(horizontal: 8),
                  child: StatusPill(label: 'QoS ${app.quickPublishQos.code}'),
                ),
              ),
              const SizedBox(width: 4),
              FilledButton.icon(
                onPressed: () {
                  app.publishTopic = _ctrl!.text;
                  app.publishQos = app.quickPublishQos;
                  PublishSheet.show(context);
                },
                icon: const Icon(Icons.send_rounded, size: 18),
                label: const Text('发布'),
              ),
            ],
          ),
        ),
      ),
    );
  }
}

class _MessageCard extends StatelessWidget {
  const _MessageCard({required this.message, required this.onTap});

  final WorkbenchMessage message;
  final VoidCallback onTap;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    final inbound = message.direction == MessageDirection.inbound;
    return TonalCard(
      onTap: onTap,
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Row(
            children: [
              StatusPill(
                label: message.direction.label,
                tone: inbound
                    ? StatusPillTone.tertiary
                    : StatusPillTone.primary,
              ),
              const SizedBox(width: 6),
              StatusPill(label: 'QoS ${message.qos.code}'),
              if (message.retain) ...[
                const SizedBox(width: 6),
                const StatusPill(
                  label: 'Retain',
                  tone: StatusPillTone.warning,
                ),
              ],
              const Spacer(),
              Text(
                '${message.byteLength} B  ${_timeLabel(message.timestamp)}',
                style: Theme.of(context).textTheme.labelSmall?.copyWith(
                      color: scheme.onSurfaceVariant,
                    ),
              ),
            ],
          ),
          const SizedBox(height: 8),
          Text(
            message.topic,
            maxLines: 2,
            overflow: TextOverflow.ellipsis,
            style: Theme.of(context).textTheme.titleSmall?.copyWith(
                  fontWeight: FontWeight.w700,
                ),
          ),
          const SizedBox(height: 6),
          MonoText(
            message.preview(),
            maxLines: 3,
            overflow: TextOverflow.ellipsis,
            style: Theme.of(context).textTheme.bodySmall,
          ),
        ],
      ),
    );
  }

  String _timeLabel(DateTime t) {
    final h = t.hour.toString().padLeft(2, '0');
    final m = t.minute.toString().padLeft(2, '0');
    final s = t.second.toString().padLeft(2, '0');
    return '$h:$m:$s';
  }
}
