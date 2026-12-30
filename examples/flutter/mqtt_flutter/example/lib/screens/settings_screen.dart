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
                    childrenPadding: EdgeInsets.zero,
                    title: const Text('能力边界'),
                    children: [
                      Text(
                        '· Keepalive 默认 0（关闭），勿假写成 60s\n'
                        '· TLS/WSS 始终校验证书链与主机名，无 skip-verify\n'
                        '· MQTT 5 keepalive 0–4、Clean Start false、Will QoS 2 为 Unsupported (6)\n'
                        '· 重连默认关闭且次数有限\n'
                        '· QoS 2 仅 PUBCOMP 为协议确认完成\n'
                        '· 取消只停本地等待，不撤回已发报文\n'
                        '· 非 MQTT broker；无 Flutter Web 原生插件；'
                        '不承诺真机 TLS 认证或 iOS 后台常驻\n'
                        '· Rust panic=abort 会终止进程',
                        style: Theme.of(context).textTheme.bodySmall?.copyWith(
                              color: scheme.onSurfaceVariant,
                              height: 1.45,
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
                      const SizedBox(height: 8),
                      FilledButton.tonal(
                        onPressed: () => app.shutdownRuntime(),
                        child: const Text('释放运行时'),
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