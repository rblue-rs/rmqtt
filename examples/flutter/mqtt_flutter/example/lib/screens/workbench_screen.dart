import 'package:flutter/material.dart';

import '../models/workbench_models.dart';
import '../widgets/app_scope.dart';
import '../widgets/workbench_tab_bar.dart';
import 'diagnostics_tab.dart';
import 'messages_tab.dart';
import 'subscriptions_tab.dart';
import 'tickets_tab.dart';

class WorkbenchScreen extends StatelessWidget {
  const WorkbenchScreen({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final tab = AppScope.of(context).workbenchTab;
        return Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            const SizedBox(height: 4),
            const WorkbenchTabBar(),
            const SizedBox(height: 6),
            Expanded(
              child: switch (tab) {
                WorkbenchTab.messages => const MessagesTab(),
                WorkbenchTab.subscriptions => const SubscriptionsTab(),
                WorkbenchTab.tickets => const TicketsTab(),
                WorkbenchTab.diagnostics => const DiagnosticsTab(),
              },
            ),
          ],
        );
      },
    );
  }
}