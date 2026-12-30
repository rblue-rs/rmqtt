import 'package:flutter/material.dart';
import 'package:rmqtt_flutter/rmqtt_flutter.dart';

import '../controllers/app_controller.dart';
import '../models/connection_profile.dart';
import '../models/workbench_models.dart';
import '../theme/app_colors.dart';
import 'app_scope.dart';
import 'ui_primitives.dart';

class SessionBar extends StatelessWidget {
  const SessionBar({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final profile = app.activeProfile;
        final state = app.connectionState;
        return Material(
          color: Theme.of(context).colorScheme.surfaceContainerLowest,
          elevation: 0,
          child: Padding(
            padding: const EdgeInsets.fromLTRB(12, 8, 12, 10),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.stretch,
              children: [
                Row(
                  children: [
                    Expanded(child: _ProfileMenu(app: app, profile: profile)),
                    const SizedBox(width: 8),
                    IconButton.filledTonal(
                      tooltip: '编辑连接',
                      onPressed: () => app.openEditor(),
                      icon: const Icon(Icons.edit_rounded, size: 20),
                    ),
                    const SizedBox(width: 8),
                    _ConnectionActions(app: app, state: state),
                  ],
                ),
                const SizedBox(height: 10),
                Wrap(
                  spacing: 6,
                  runSpacing: 6,
                  children: [
                    StatusPill(
                      label: state.zhLabel,
                      tone: state == MqttConnectionState.connected
                          ? StatusPillTone.tertiary
                          : StatusPillTone.tonal,
                    ),
                    StatusPill(label: profile.protocol.shortLabel),
                    StatusPill(label: profile.transport.label),
                    StatusPill(
                      label: 'KA ${profile.keepAliveSeconds}s',
                    ),
                    StatusPill(
                      label:
                          'SP ${app.sessionPresent ?? '—'}',
                    ),
                  ],
                ),
              ],
            ),
          ),
        );
      },
    );
  }
}

class _ProfileMenu extends StatelessWidget {
  const _ProfileMenu({required this.app, required this.profile});

  final AppController app;
  final ConnectionProfile profile;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    return Material(
      color: scheme.surfaceContainerHigh,
      borderRadius: BorderRadius.circular(AppColors.radiusInput),
      child: PopupMenuButton<String>(
        tooltip: '切换档案',
        position: PopupMenuPosition.under,
        onSelected: (id) => app.selectProfile(id, openWorkbench: true),
        itemBuilder: (context) => [
          for (final p in app.profiles)
            PopupMenuItem(
              value: p.id,
              child: ListTile(
                contentPadding: EdgeInsets.zero,
                dense: true,
                title: Text(p.name),
                subtitle: Text(p.endpointLabel),
                trailing: p.id == app.activeProfileId
                    ? Icon(Icons.check_rounded, color: scheme.primary)
                    : null,
              ),
            ),
        ],
        child: Padding(
          padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 10),
          child: Row(
            children: [
              Container(
                width: 8,
                height: 8,
                margin: const EdgeInsets.only(right: 8),
                decoration: BoxDecoration(
                  shape: BoxShape.circle,
                  color: app.connectionState == MqttConnectionState.connected
                      ? scheme.tertiary
                      : scheme.onSurfaceVariant.withValues(alpha: 0.45),
                ),
              ),
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(
                      profile.name,
                      style: Theme.of(context).textTheme.titleSmall?.copyWith(
                            fontWeight: FontWeight.w700,
                          ),
                      maxLines: 1,
                      overflow: TextOverflow.ellipsis,
                    ),
                    Text(
                      profile.endpointLabel,
                      style: Theme.of(context).textTheme.bodySmall?.copyWith(
                            color: scheme.onSurfaceVariant,
                          ),
                    ),
                  ],
                ),
              ),
              Icon(Icons.expand_more_rounded, color: scheme.onSurfaceVariant),
            ],
          ),
        ),
      ),
    );
  }
}

class _ConnectionActions extends StatelessWidget {
  const _ConnectionActions({required this.app, required this.state});

  final AppController app;
  final MqttConnectionState state;

  @override
  Widget build(BuildContext context) {
    switch (state) {
      case MqttConnectionState.disconnected:
      case MqttConnectionState.closed:
        return FilledButton(
          onPressed: app.canConnectActive ? () => app.connect() : null,
          child: const Text('连接'),
        );
      case MqttConnectionState.connecting:
        return FilledButton.tonal(
          onPressed: () => app.cancelConnect(),
          child: const Text('取消'),
        );
      case MqttConnectionState.connected:
      case MqttConnectionState.reconnecting:
        return _DisconnectSplit(app: app);
      case MqttConnectionState.disconnecting:
      case MqttConnectionState.draining:
        return FilledButton.tonal(
          onPressed: null,
          child: Text(state.zhLabel),
        );
    }
  }
}

class _DisconnectSplit extends StatelessWidget {
  const _DisconnectSplit({required this.app});

  final AppController app;

  @override
  Widget build(BuildContext context) {
    return Row(
      mainAxisSize: MainAxisSize.min,
      children: [
        FilledButton(
          onPressed: () => app.disconnect(),
          child: const Text('断开'),
        ),
        const SizedBox(width: 4),
        Material(
          color: Theme.of(context).colorScheme.primary,
          borderRadius: const BorderRadius.horizontal(
            right: Radius.circular(24),
          ),
          child: PopupMenuButton<_DisconnectAction>(
            tooltip: '更多断开选项',
            color: Theme.of(context).colorScheme.surfaceContainerLowest,
            icon: Icon(
              Icons.expand_more_rounded,
              color: Theme.of(context).colorScheme.onPrimary,
            ),
            onSelected: (action) {
              switch (action) {
                case _DisconnectAction.drain:
                  app.drainClose();
                case _DisconnectAction.force:
                  app.forceClose();
                case _DisconnectAction.disconnect:
                  app.disconnect();
              }
            },
            itemBuilder: (context) => const [
              PopupMenuItem(
                value: _DisconnectAction.disconnect,
                child: Text('正常断开'),
              ),
              PopupMenuItem(
                value: _DisconnectAction.drain,
                child: Text('排空后关闭'),
              ),
              PopupMenuItem(
                value: _DisconnectAction.force,
                child: Text('强制关闭'),
              ),
            ],
          ),
        ),
      ],
    );
  }
}

enum _DisconnectAction { disconnect, drain, force }