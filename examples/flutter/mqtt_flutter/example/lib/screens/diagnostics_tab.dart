import 'package:flutter/material.dart';
import 'package:flutter/services.dart';

import '../models/workbench_models.dart';
import '../widgets/app_scope.dart';
import '../widgets/ui_primitives.dart';

class DiagnosticsTab extends StatelessWidget {
  const DiagnosticsTab({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final scheme = Theme.of(context).colorScheme;
        return ListView(
          padding: const EdgeInsets.fromLTRB(12, 10, 12, 24),
          children: [
            TonalCard(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.stretch,
                children: [
                  const SectionTitle('运行时控制'),
                  Wrap(
                    spacing: 8,
                    runSpacing: 8,
                    children: [
                      FilledButton.tonal(
                        onPressed: () => app.shutdownRuntime(),
                        child: const Text('关闭运行时'),
                      ),
                      FilledButton.tonal(
                        onPressed: () async {
                          final text = app.redactedDiagnosticSummary();
                          await Clipboard.setData(ClipboardData(text: text));
                          app.showToast('已复制脱敏摘要');
                        },
                        child: const Text('复制脱敏摘要'),
                      ),
                    ],
                  ),
                ],
              ),
            ),
            const SizedBox(height: 10),
            const SectionTitle('错误代码（1–21）'),
            for (final entry in ErrorCatalog.entries.entries)
              Padding(
                padding: const EdgeInsets.only(bottom: 8),
                child: TonalCard(
                  child: Row(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      StatusPill(label: '${entry.key}'),
                      const SizedBox(width: 10),
                      Expanded(
                        child: Column(
                          crossAxisAlignment: CrossAxisAlignment.start,
                          children: [
                            Text(
                              entry.value.name,
                              style: Theme.of(context)
                                  .textTheme
                                  .titleSmall
                                  ?.copyWith(fontWeight: FontWeight.w700),
                            ),
                            Text(
                              entry.value.message,
                              style: Theme.of(context)
                                  .textTheme
                                  .bodySmall
                                  ?.copyWith(color: scheme.onSurfaceVariant),
                            ),
                          ],
                        ),
                      ),
                    ],
                  ),
                ),
              ),
            const SizedBox(height: 12),
            const SectionTitle('事件日志'),
            if (app.logs.isEmpty)
              Text(
                '暂无日志',
                style: Theme.of(context).textTheme.bodyMedium?.copyWith(
                      color: scheme.onSurfaceVariant,
                    ),
              )
            else
              for (final log in app.logs.take(40))
                Padding(
                  padding: const EdgeInsets.only(bottom: 8),
                  child: TonalCard(
                    padding: const EdgeInsets.all(12),
                    child: Row(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        StatusPill(label: log.badge),
                        const SizedBox(width: 8),
                        Expanded(
                          child: Text(log.message),
                        ),
                      ],
                    ),
                  ),
                ),
          ],
        );
      },
    );
  }
}