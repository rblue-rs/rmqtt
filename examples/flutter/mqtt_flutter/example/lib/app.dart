import 'package:flutter/material.dart';

import 'controllers/app_controller.dart';
import 'models/workbench_models.dart';
import 'screens/app_shell.dart';
import 'theme/app_theme.dart';
import 'widgets/app_scope.dart';

class MqttDemoApp extends StatelessWidget {
  const MqttDemoApp({required this.controller, super.key});

  final AppController controller;

  @override
  Widget build(BuildContext context) {
    return AppScope(
      controller: controller,
      child: ListenableBuilder(
        listenable: controller,
        builder: (context, _) {
          final themePref = controller.settings.theme;
          final mode = switch (themePref) {
            ThemePreference.system => ThemeMode.system,
            ThemePreference.light => ThemeMode.light,
            ThemePreference.dark => ThemeMode.dark,
          };
          return MaterialApp(
            title: 'MQTT 企业演示',
            debugShowCheckedModeBanner: false,
            theme: AppTheme.light(),
            darkTheme: AppTheme.dark(),
            themeMode: mode,
            home: const AppShell(),
          );
        },
      ),
    );
  }
}