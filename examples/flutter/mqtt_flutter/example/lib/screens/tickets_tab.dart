import 'package:flutter/material.dart';
import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import '../models/connection_profile.dart';
import '../models/workbench_models.dart';
import '../theme/app_theme.dart';
import '../widgets/app_scope.dart';
import '../widgets/ui_primitives.dart';

class TicketsTab extends StatelessWidget {
  const TicketsTab({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final tickets = app.tickets;
        final scheme = Theme.of(context).colorScheme;
        final extras = AppExtraColors.of(context);
        if (tickets.isEmpty) {
          return Center(
            child: Text(
              '尚无发布票据',
              style: Theme.of(context).textTheme.bodyLarge?.copyWith(
                    color: scheme.onSurfaceVariant,
                  ),
            ),
          );
        }
        return ListView.builder(
          padding: const EdgeInsets.fromLTRB(12, 10, 12, 24),
          itemCount: tickets.length,
          itemBuilder: (context, index) {
            final ticket = tickets[index];
            return Padding(
              padding: const EdgeInsets.only(bottom: 10),
              child: TonalCard(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Row(
                      children: [
                        Expanded(
                          child: MonoText(
                            ticket.topic,
                            maxLines: 2,
                            overflow: TextOverflow.ellipsis,
                            style: const TextStyle(fontWeight: FontWeight.w700),
                          ),
                        ),
                        Text(
                          '#${ticket.operationId}',
                          style: Theme.of(context).textTheme.labelSmall,
                        ),
                      ],
                    ),
                    const SizedBox(height: 8),
                    Wrap(
                      spacing: 6,
                      children: [
                        StatusPill(label: 'QoS ${ticket.qos.code}'),
                        if (ticket.retain) const StatusPill(label: 'Retain'),
                        if (ticket.packetId != null)
                          StatusPill(label: 'pid ${ticket.packetId}'),
                      ],
                    ),
                    const SizedBox(height: 12),
                    _QoSProgress(ticket: ticket, extras: extras, scheme: scheme),
                    if (ticket.errorCode != null) ...[
                      const SizedBox(height: 8),
                      Text(
                        ErrorCatalog.label(ticket.errorCode!),
                        style: Theme.of(context).textTheme.bodySmall?.copyWith(
                              color: scheme.error,
                            ),
                      ),
                    ],
                  ],
                ),
              ),
            );
          },
        );
      },
    );
  }
}

class _QoSProgress extends StatelessWidget {
  const _QoSProgress({
    required this.ticket,
    required this.extras,
    required this.scheme,
  });

  final PublishTicketView ticket;
  final AppExtraColors extras;
  final ColorScheme scheme;

  @override
  Widget build(BuildContext context) {
    final stages = _stagesFor(ticket.qos);
    final activeIndex = _activeIndex(ticket);
    return Row(
      children: [
        for (var i = 0; i < stages.length; i++) ...[
          if (i > 0)
            Expanded(
              child: Container(
                height: 4,
                margin: const EdgeInsets.symmetric(horizontal: 4),
                decoration: BoxDecoration(
                  color: i <= activeIndex
                      ? scheme.primary
                      : scheme.surfaceContainerHighest,
                  borderRadius: BorderRadius.circular(4),
                ),
              ),
            ),
          _StageDot(
            label: stages[i],
            state: _dotState(i, activeIndex, ticket),
            extras: extras,
            scheme: scheme,
          ),
        ],
      ],
    );
  }

  List<String> _stagesFor(MqttQos qos) {
    switch (qos) {
      case MqttQos.atMostOnce:
        return const ['排队', '已发'];
      case MqttQos.atLeastOnce:
        return const ['排队', '已发', 'PUBACK'];
      case MqttQos.exactlyOnce:
        return const ['排队', '已发', 'PUBREC', 'PUBREL', 'PUBCOMP'];
    }
  }

  int _activeIndex(PublishTicketView ticket) {
    switch (ticket.stage) {
      case TicketUiStage.queued:
        return 0;
      case TicketUiStage.sent:
        return 1;
      case TicketUiStage.pubrec:
        return ticket.qos == MqttQos.exactlyOnce ? 2 : 1;
      case TicketUiStage.pubrel:
        return 3;
      case TicketUiStage.acknowledged:
        return _stagesFor(ticket.qos).length - 1;
      case TicketUiStage.failed:
        return 0;
    }
  }

  _DotVisual _dotState(int index, int activeIndex, PublishTicketView ticket) {
    if (ticket.stage == TicketUiStage.failed) {
      return _DotVisual.error;
    }
    if (index < activeIndex) return _DotVisual.done;
    if (index == activeIndex) {
      if (ticket.qos == MqttQos.exactlyOnce &&
          (ticket.stage == TicketUiStage.pubrec ||
              ticket.stage == TicketUiStage.pubrel)) {
        return _DotVisual.amber;
      }
      if (ticket.stage == TicketUiStage.acknowledged ||
          (ticket.qos == MqttQos.atMostOnce &&
              ticket.stage == TicketUiStage.sent)) {
        return _DotVisual.done;
      }
      return _DotVisual.active;
    }
    return _DotVisual.pending;
  }
}

enum _DotVisual { pending, active, amber, done, error }

class _StageDot extends StatelessWidget {
  const _StageDot({
    required this.label,
    required this.state,
    required this.extras,
    required this.scheme,
  });

  final String label;
  final _DotVisual state;
  final AppExtraColors extras;
  final ColorScheme scheme;

  @override
  Widget build(BuildContext context) {
    Color bg;
    Color fg;
    switch (state) {
      case _DotVisual.pending:
        bg = scheme.surfaceContainerHighest;
        fg = scheme.onSurfaceVariant;
      case _DotVisual.active:
        bg = scheme.primary;
        fg = scheme.onPrimary;
      case _DotVisual.amber:
        bg = extras.warningContainer;
        fg = extras.onWarningContainer;
      case _DotVisual.done:
        bg = scheme.tertiaryContainer;
        fg = scheme.onTertiaryContainer;
      case _DotVisual.error:
        bg = scheme.errorContainer;
        fg = scheme.onErrorContainer;
    }
    return Column(
      children: [
        Material(
          color: bg,
          shape: const CircleBorder(),
          child: const SizedBox(width: 12, height: 12),
        ),
        const SizedBox(height: 4),
        Text(
          label,
          style: Theme.of(context).textTheme.labelSmall?.copyWith(color: fg),
        ),
      ],
    );
  }
}