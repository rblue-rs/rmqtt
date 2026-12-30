import 'package:flutter/material.dart';

import '../models/workbench_models.dart';
import '../theme/app_colors.dart';
import '../widgets/app_navigation.dart';
import '../widgets/app_scope.dart';
import '../widgets/connection_banner.dart';
import '../widgets/session_bar.dart';
import 'profiles_screen.dart';
import 'settings_screen.dart';
import 'workbench_screen.dart';

class AppShell extends StatelessWidget {
  const AppShell({super.key});

  bool _isTablet(BuildContext context) =>
      MediaQuery.sizeOf(context).width >= AppColors.tabletBreakpoint;

  @override
  Widget build(BuildContext context) {
    final tablet = _isTablet(context);
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        if (!app.ready) {
          return const Scaffold(
            body: Center(child: CircularProgressIndicator()),
          );
        }
        final body = switch (app.nav) {
          NavSection.workbench => const WorkbenchScreen(),
          NavSection.profiles => const ProfilesScreen(),
          NavSection.settings => const SettingsScreen(),
        };
        final content = Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            if (app.nav == NavSection.workbench) const SessionBar(),
            const ConnectionBanner(),
            Expanded(child: body),
          ],
        );
        return Scaffold(
          body: Stack(
            children: [
              Row(
                crossAxisAlignment: CrossAxisAlignment.stretch,
                children: [
                  if (tablet) const AppSidebar(),
                  Expanded(child: content),
                ],
              ),
              if (app.toast != null)
                Positioned(
                  left: 16,
                  right: 16,
                  bottom: tablet ? 24 : 88,
                  child: _ToastBanner(message: app.toast!),
                ),
              if (!tablet)
                const Positioned(
                  left: 0,
                  right: 0,
                  bottom: 0,
                  child: FloatingStadiumNav(),
                ),
            ],
          ),
        );
      },
    );
  }
}

class _ToastBanner extends StatelessWidget {
  const _ToastBanner({required this.message});

  final String message;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    return Material(
      elevation: 4,
      shadowColor: Colors.black26,
      color: scheme.inverseSurface,
      borderRadius: BorderRadius.circular(16),
      child: Padding(
        padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 12),
        child: Text(
          message,
          textAlign: TextAlign.center,
          style: Theme.of(context)
              .textTheme
              .bodyMedium
              ?.copyWith(color: scheme.onInverseSurface),
        ),
      ),
    );
  }
}