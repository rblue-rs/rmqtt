import 'package:flutter/material.dart';
import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import '../models/connection_profile.dart';
import '../validation/profile_validator.dart';
import '../widgets/app_scope.dart';
import '../widgets/ui_primitives.dart';

class SubscriptionsTab extends StatefulWidget {
  const SubscriptionsTab({super.key});

  @override
  State<SubscriptionsTab> createState() => _SubscriptionsTabState();
}

class _SubscriptionsTabState extends State<SubscriptionsTab> {
  final _topicCtrl = TextEditingController();
  MqttQos _qos = MqttQos.atLeastOnce;

  @override
  void dispose() {
    _topicCtrl.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final scheme = Theme.of(context).colorScheme;
        return Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Padding(
              padding: const EdgeInsets.fromLTRB(12, 10, 12, 0),
              child: Row(
                children: [
                  Expanded(
                    child: TextField(
                      controller: _topicCtrl,
                      decoration: const InputDecoration(
                        hintText: 'Topic 过滤器（支持 + / #）',
                      ),
                    ),
                  ),
                  const SizedBox(width: 8),
                  FilledButton(
                    onPressed: app.connectionState == MqttConnectionState.connected
                        ? () => app.subscribe(_topicCtrl.text, _qos)
                        : null,
                    child: const Text('订阅'),
                  ),
                ],
              ),
            ),
            Padding(
              padding: const EdgeInsets.fromLTRB(12, 8, 12, 0),
              child: PillSegmentBar<MqttQos>(
                values: MqttQos.values,
                selected: _qos,
                labelOf: (q) => 'QoS ${q.code}',
                onSelected: (q) => setState(() => _qos = q),
              ),
            ),
            Padding(
              padding: const EdgeInsets.fromLTRB(12, 10, 12, 8),
              child: Wrap(
                spacing: 8,
                children: [
                  StatusPill(
                    label:
                        '${app.subscriptions.length}/${ProfileValidator.maxSubscriptionKeys}',
                  ),
                  StatusPill(
                    label:
                        '${app.subscriptionByteUsage}/${ProfileValidator.maxSubscriptionBytes} B',
                  ),
                ],
              ),
            ),
            Expanded(
              child: app.subscriptions.isEmpty
                  ? Center(
                      child: Text(
                        '尚无订阅',
                        style: Theme.of(context).textTheme.bodyLarge?.copyWith(
                              color: scheme.onSurfaceVariant,
                            ),
                      ),
                    )
                  : ListView.builder(
                      padding: const EdgeInsets.fromLTRB(12, 0, 12, 24),
                      itemCount: app.subscriptions.length,
                      itemBuilder: (context, index) {
                        final sub = app.subscriptions[index];
                        return Padding(
                          padding: const EdgeInsets.only(bottom: 8),
                          child: TonalCard(
                            child: Row(
                              crossAxisAlignment: CrossAxisAlignment.start,
                              children: [
                                Expanded(
                                  child: Column(
                                    crossAxisAlignment:
                                        CrossAxisAlignment.start,
                                    children: [
                                      MonoText(
                                        sub.topic,
                                        maxLines: 3,
                                      ),
                                      const SizedBox(height: 6),
                                      Wrap(
                                        spacing: 6,
                                        children: [
                                          StatusPill(
                                            label:
                                                'QoS ${sub.requestedQos.code}→${sub.grantedQos.code}',
                                          ),
                                          StatusPill(
                                            label: '${sub.messageCount} 条',
                                            tonal: true,
                                          ),
                                        ],
                                      ),
                                    ],
                                  ),
                                ),
                                FilledButton.tonal(
                                  onPressed: () =>
                                      app.unsubscribe(sub.topic),
                                  child: const Text('取消'),
                                ),
                              ],
                            ),
                          ),
                        );
                      },
                    ),
            ),
          ],
        );
      },
    );
  }
}