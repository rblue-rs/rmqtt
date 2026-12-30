import 'package:flutter/material.dart';

import '../models/connection_profile.dart';
import '../models/workbench_models.dart';
import '../theme/app_colors.dart';
import '../theme/app_theme.dart';
import 'app_scope.dart';
import 'ui_primitives.dart';

class AppSidebar extends StatelessWidget {
  const AppSidebar({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final extras = AppExtraColors.of(context);
        final scheme = Theme.of(context).colorScheme;
        return Material(
          color: extras.sidebar,
          child: SizedBox(
            width: AppColors.sidebarWidth,
            child: SafeArea(
              child: Padding(
                padding: const EdgeInsets.fromLTRB(16, 16, 16, 12),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.stretch,
                  children: [
                    Row(
                      children: [
                        Icon(Icons.sensors_rounded, color: scheme.primary),
                        const SizedBox(width: 8),
                        Expanded(
                          child: Text(
                            'rmqtt_flutter',
                            style: Theme.of(context)
                                .textTheme
                                .titleMedium
                                ?.copyWith(fontWeight: FontWeight.w800),
                          ),
                        ),
                        IconButton.filledTonal(
                          tooltip: '切换主题',
                          onPressed: () {
                            final next =
                                app.settings.theme == ThemePreference.dark
                                    ? ThemePreference.light
                                    : ThemePreference.dark;
                            app.setTheme(next);
                          },
                          icon: Icon(
                            app.settings.theme == ThemePreference.dark
                                ? Icons.light_mode_rounded
                                : Icons.dark_mode_rounded,
                          ),
                        ),
                      ],
                    ),
                    const SizedBox(height: 16),
                    Expanded(
                      child: ListView.separated(
                        itemCount: app.profiles.length,
                        separatorBuilder: (_, __) => const SizedBox(height: 8),
                        itemBuilder: (context, index) {
                          final profile = app.profiles[index];
                          final active = profile.id == app.activeProfileId;
                          return _ProfileRailCard(
                            profile: profile,
                            active: active,
                            onTap: () => app.selectProfile(
                              profile.id,
                              openWorkbench: true,
                            ),
                          );
                        },
                      ),
                    ),
                    const SizedBox(height: 12),
                    FilledButton.icon(
                      onPressed: () => app.createProfile(),
                      icon: const Icon(Icons.add_rounded),
                      label: const Text('新建档案'),
                    ),
                    const SizedBox(height: 8),
                    FilledButton.tonal(
                      onPressed: () => app.setNav(NavSection.profiles),
                      child: const Text('管理'),
                    ),
                    const SizedBox(height: 8),
                    FilledButton.tonal(
                      onPressed: () => app.setNav(NavSection.settings),
                      child: const Text('设置'),
                    ),
                  ],
                ),
              ),
            ),
          ),
        );
      },
    );
  }
}

class _ProfileRailCard extends StatelessWidget {
  const _ProfileRailCard({
    required this.profile,
    required this.active,
    required this.onTap,
  });

  final ConnectionProfile profile;
  final bool active;
  final VoidCallback onTap;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    final extras = AppExtraColors.of(context);
    return Material(
      color: active ? scheme.primary : extras.sidebarItem,
      borderRadius: BorderRadius.circular(AppColors.radiusInput),
      child: InkWell(
        onTap: onTap,
        borderRadius: BorderRadius.circular(AppColors.radiusInput),
        child: Padding(
          padding: const EdgeInsets.all(12),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Text(
                profile.name,
                maxLines: 1,
                overflow: TextOverflow.ellipsis,
                style: Theme.of(context).textTheme.titleSmall?.copyWith(
                      color: active ? scheme.onPrimary : scheme.onSurface,
                      fontWeight: FontWeight.w700,
                    ),
              ),
              const SizedBox(height: 4),
              Text(
                profile.endpointLabel,
                maxLines: 1,
                overflow: TextOverflow.ellipsis,
                style: Theme.of(context).textTheme.bodySmall?.copyWith(
                      color: active
                          ? scheme.onPrimary.withValues(alpha: 0.85)
                          : scheme.onSurfaceVariant,
                    ),
              ),
              const SizedBox(height: 8),
              StatusPill(
                label: profile.transport.label,
                tone: active ? StatusPillTone.custom : StatusPillTone.tonal,
                background: active
                    ? scheme.onPrimary.withValues(alpha: 0.18)
                    : null,
                foreground: active ? scheme.onPrimary : null,
              ),
            ],
          ),
        ),
      ),
    );
  }
}

class FloatingStadiumNav extends StatelessWidget {
  const FloatingStadiumNav({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final extras = AppExtraColors.of(context);
        final index = NavSection.values.indexOf(app.nav);
        return SafeArea(
          minimum: const EdgeInsets.fromLTRB(20, 0, 20, 12),
          child: Material(
            elevation: 3,
            shadowColor: Colors.black26,
            color: extras.floatingBar,
            shape: const StadiumBorder(),
            child: NavigationBar(
              height: 64,
              selectedIndex: index,
              onDestinationSelected: (i) => app.setNav(NavSection.values[i]),
              backgroundColor: Colors.transparent,
              elevation: 0,
              indicatorColor: Theme.of(context).colorScheme.primary,
              destinations: [
                for (final section in NavSection.values)
                  NavigationDestination(
                    icon: Icon(_iconFor(section)),
                    selectedIcon: Icon(
                      _iconFor(section),
                      color: Theme.of(context).colorScheme.onPrimary,
                    ),
                    label: section.label,
                  ),
              ],
            ),
          ),
        );
      },
    );
  }

  IconData _iconFor(NavSection section) {
    switch (section) {
      case NavSection.workbench:
        return Icons.dashboard_rounded;
      case NavSection.profiles:
        return Icons.folder_copy_rounded;
      case NavSection.settings:
        return Icons.settings_rounded;
    }
  }
}
