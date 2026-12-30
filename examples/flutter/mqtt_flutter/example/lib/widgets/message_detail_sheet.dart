import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import '../models/connection_profile.dart';
import '../models/workbench_models.dart';
import 'app_scope.dart';
import 'publish_sheet.dart';
import 'ui_primitives.dart';

class MessageDetailSheet extends StatefulWidget {
  const MessageDetailSheet({required this.message, super.key});

  final WorkbenchMessage message;

  static Future<void> show(BuildContext context, WorkbenchMessage message) {
    return showModalBottomSheet<void>(
      context: context,
      isScrollControlled: true,
      useSafeArea: true,
      builder: (context) => MessageDetailSheet(message: message),
    );
  }

  @override
  State<MessageDetailSheet> createState() => _MessageDetailSheetState();
}

class _MessageDetailSheetState extends State<MessageDetailSheet> {
  late PayloadFormat _viewFormat;

  @override
  void initState() {
    super.initState();
    _viewFormat = widget.message.formatHint;
  }

  String _displayBody(WorkbenchMessage message) {
    return message.preview(format: _viewFormat);
  }

  @override
  Widget build(BuildContext context) {
    final message = widget.message;
    final scheme = Theme.of(context).colorScheme;
    return DraggableScrollableSheet(
      expand: false,
      initialChildSize: 0.72,
      minChildSize: 0.4,
      maxChildSize: 0.95,
      builder: (context, scrollController) {
        return ListenableBuilder(
          listenable: AppScope.of(context),
          builder: (context, _) {
            final app = AppScope.of(context);
            return Material(
              color: scheme.surfaceContainerLowest,
              child: ListView(
                controller: scrollController,
                padding: const EdgeInsets.fromLTRB(20, 16, 20, 28),
                children: [
                  Row(
                    children: [
                      Text(
                        '消息详情',
                        style:
                            Theme.of(context).textTheme.titleLarge?.copyWith(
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
                  const SizedBox(height: 10),
                  Wrap(
                    spacing: 6,
                    runSpacing: 6,
                    children: [
                      StatusPill(
                        label: message.direction.label,
                        tone: message.direction == MessageDirection.inbound
                            ? StatusPillTone.tertiary
                            : StatusPillTone.primary,
                      ),
                      StatusPill(label: 'QoS ${message.qos.code}'),
                      if (message.retain)
                        const StatusPill(
                          label: 'Retain',
                          tone: StatusPillTone.warning,
                        ),
                    ],
                  ),
                  const SizedBox(height: 14),
                  Row(
                    children: [
                      Expanded(
                        child: MonoText(
                          message.topic,
                          maxLines: 3,
                        ),
                      ),
                      IconButton.filledTonal(
                        tooltip: '复制 Topic',
                        onPressed: () async {
                          await Clipboard.setData(
                            ClipboardData(text: message.topic),
                          );
                          app.showToast('已复制 Topic');
                        },
                        icon: const Icon(Icons.copy_rounded, size: 20),
                      ),
                    ],
                  ),
                  const SizedBox(height: 12),
                  Text('查看为', style: Theme.of(context).textTheme.labelLarge),
                  const SizedBox(height: 6),
                  PillSegmentBar<PayloadFormat>(
                    values: PayloadFormat.values,
                    selected: _viewFormat,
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
                    onSelected: (f) => setState(() => _viewFormat = f),
                  ),
                  const SizedBox(height: 12),
                  TonalCard(
                    child: MonoText(
                      _displayBody(message),
                      maxLines: null,
                    ),
                  ),
                  const SizedBox(height: 16),
                  FilledButton.tonal(
                    onPressed: () async {
                      await Clipboard.setData(
                        ClipboardData(text: _displayBody(message)),
                      );
                      app.showToast('已复制 Payload');
                    },
                    child: const Text('复制 Payload'),
                  ),
                  const SizedBox(height: 8),
                  FilledButton(
                    onPressed: () {
                      app.loadMessageIntoPublisher(message);
                      Navigator.pop(context);
                      PublishSheet.show(context);
                    },
                    child: const Text('载入发布器'),
                  ),
                ],
              ),
            );
          },
        );
      },
    );
  }
}