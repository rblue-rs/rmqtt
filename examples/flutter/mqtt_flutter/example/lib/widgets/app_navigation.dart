import 'package:flutter/material.dart';

import '../models/workbench_models.dart';
import '../theme/app_colors.dart';
import '../theme/app_theme.dart';
import 'app_scope.dart';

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
                padding: const EdgeInsets.all(16),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.stretch,
                  children: [
                    Text(
                      'MQTT 工作台',
                      style: Theme.of(context).textTheme.titleLarge?.copyWith(
                            fontWeight: FontWeight.w800,
                          ),
                    ),
                    Text(
                      '企业演示客户端',
                      style: Theme.of(context).textTheme.bodySmall?.copyWith(
                            color: scheme.onSurfaceVariant,
                          ),
                    ),
                    const SizedBox(height: 20),
                    _NavTile(
                      section: NavSection.workbench,
                      selected: app.nav == NavSection.workbench,
                      icon: Icons.dashboard_rounded,
                      onTap: () => app.setNav(NavSection.workbench),
                    ),
                    const SizedBox(height: 8),
                    _NavTile(
                      section: NavSection.profiles,
                      selected: app.nav == NavSection.profiles,
                      icon: Icons.folder_copy_rounded,
                      onTap: () => app.setNav(NavSection.profiles),
                    ),
                    const SizedBox(height: 8),
                    _NavTile(
                      section: NavSection.settings,
                      selected: app.nav == NavSection.settings,
                      icon: Icons.settings_rounded,
                      onTap: () => app.setNav(NavSection.settings),
                    ),
                    const Spacer(),
                    Text(
                      app.activeProfile.name,
                      maxLines: 1,
                      overflow: TextOverflow.ellipsis,
                      style: Theme.of(context).textTheme.labelLarge,
                    ),
                    Text(
                      app.connectionState.zhLabel,
                      style: Theme.of(context).textTheme.bodySmall?.copyWith(
                            color: scheme.onSurfaceVariant,
                          ),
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

class _NavTile extends StatelessWidget {
  const _NavTile({
    required this.section,
    required this.selected,
    required this.icon,
    required this.onTap,
  });

  final NavSection section;
  final bool selected;
  final IconData icon;
  final VoidCallback onTap;

  @override
  Widget build(BuildContext context) {
    final extras = AppExtraColors.of(context);
    final scheme = Theme.of(context).colorScheme;
    final bg = selected ? scheme.primaryContainer : extras.sidebarItem;
    final fg = selected ? scheme.onPrimaryContainer : scheme.onSurface;
    return Material(
      color: bg,
      borderRadius: BorderRadius.circular(AppColors.radiusInput),
      child: InkWell(
        onTap: onTap,
        borderRadius: BorderRadius.circular(AppColors.radiusInput),
        child: Padding(
          padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 12),
          child: Row(
            children: [
              Icon(icon, color: fg, size: 22),
              const SizedBox(width: 12),
              Text(
                section.label,
                style: Theme.of(context).textTheme.titleSmall?.copyWith(
                      color: fg,
                      fontWeight: FontWeight.w700,
                    ),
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
                    selectedIcon: Icon(_iconFor(section)),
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