import 'package:flutter/material.dart';
import 'package:flutter/services.dart';

import '../models/workbench_models.dart';
import '../widgets/app_scope.dart';
import '../widgets/ui_primitives.dart';

class SettingsScreen extends StatelessWidget {
  const SettingsScreen({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final scheme = Theme.of(context).colorScheme;
        return ListView(
          padding: const EdgeInsets.fromLTRB(16, 12, 16, 32),
          children: [
            Text(
              '设置',
              style: Theme.of(context).textTheme.titleLarge?.copyWith(
                    fontWeight: FontWeight.w800,
                  ),
            ),
            const SizedBox(height: 12),
            TonalCard(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.stretch,
                children: [
                  const SectionTitle('外观'),
                  Text('主题', style: Theme.of(context).textTheme.labelLarge),
                  const SizedBox(height: 6),
                  PillSegmentBar<ThemePreference>(
                    values: ThemePreference.values,
                    selected: app.settings.theme,
                    labelOf: (t) {
                      switch (t) {
                        case ThemePreference.system:
                          return '跟随系统';
                        case ThemePreference.light:
                          return '浅色';
                        case ThemePreference.dark:
                          return '深色';
                      }
                    },
                    onSelected: app.setTheme,
                  ),
                ],
              ),
            ),
            const SizedBox(height: 10),
            TonalCard(
              child: SwitchListTile(
                contentPadding: EdgeInsets.zero,
                title: const Text('仅内存模式'),
                subtitle: const Text('关闭后不写入 SharedPreferences'),
                value: app.settings.memoryOnly,
                onChanged: app.setMemoryOnly,
              ),
            ),
            const SizedBox(height: 10),
            TonalCard(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.stretch,
                children: [
                  const SectionTitle('关于与能力边界'),
                  ExpansionTile(
                    tilePadding: EdgeInsets.zero,
                    title: const Text('实验性 FFI 客户端说明'),
                    children: [
                      Text(
                        '本演示用于展示 rmqtt_flutter 的企业工作台 UI。'
                        'Rust panic=abort；iOS 不保证后台长连接；'
                        '构建成功不等于真机 TLS 验证。',
                        style: Theme.of(context).textTheme.bodySmall?.copyWith(
                              color: scheme.onSurfaceVariant,
                            ),
                      ),
                      const SizedBox(height: 8),
                      FilledButton.tonal(
                        onPressed: () async {
                          final text = app.redactedDiagnosticSummary();
                          await Clipboard.setData(ClipboardData(text: text));
                          app.showToast('已复制脱敏摘要');
                        },
                        child: const Text('复制脱敏诊断'),
                      ),
                    ],
                  ),
                ],
              ),
            ),
            const SizedBox(height: 10),
            FilledButton.tonal(
              onPressed: () => app.resetDemoData(),
              child: const Text('重置演示数据'),
            ),
          ],
        );
      },
    );
  }
}