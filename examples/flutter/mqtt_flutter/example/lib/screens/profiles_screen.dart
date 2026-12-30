import 'package:flutter/material.dart';

import '../models/connection_profile.dart';
import '../models/validation_issue.dart';
import '../theme/app_theme.dart';
import '../widgets/app_scope.dart';
import '../widgets/ui_primitives.dart';
import 'profile_editor_screen.dart';

class ProfilesScreen extends StatelessWidget {
  const ProfilesScreen({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        if (app.editingOpen) {
          return const ProfileEditorScreen();
        }
        final scheme = Theme.of(context).colorScheme;
        return Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Padding(
              padding: const EdgeInsets.fromLTRB(16, 12, 16, 8),
              child: Row(
                children: [
                  Text(
                    '连接档案',
                    style: Theme.of(context).textTheme.titleLarge?.copyWith(
                          fontWeight: FontWeight.w800,
                        ),
                  ),
                  const Spacer(),
                  FilledButton.tonal(
                    onPressed: () => app.createProfile(),
                    child: const Text('新建'),
                  ),
                ],
              ),
            ),
            Expanded(
              child: ListView.builder(
                padding: const EdgeInsets.fromLTRB(12, 0, 12, 24),
                itemCount: app.profiles.length,
                itemBuilder: (context, index) {
                  final profile = app.profiles[index];
                  final active = profile.id == app.activeProfileId;
                  final issues = app.validateProfile(profile);
                  final unsupported = issues
                      .where((i) => i.kind == ValidationKind.unsupported)
                      .length;
                  return Padding(
                    padding: const EdgeInsets.only(bottom: 8),
                    child: TonalCard(
                      onTap: () => app.selectProfile(profile.id),
                      child: Row(
                        children: [
                          Expanded(
                            child: Column(
                              crossAxisAlignment: CrossAxisAlignment.start,
                              children: [
                                Text(
                                  profile.name,
                                  style: Theme.of(context)
                                      .textTheme
                                      .titleMedium
                                      ?.copyWith(fontWeight: FontWeight.w700),
                                ),
                                Text(
                                  profile.endpointLabel,
                                  style: Theme.of(context)
                                      .textTheme
                                      .bodySmall
                                      ?.copyWith(
                                        color: scheme.onSurfaceVariant,
                                      ),
                                ),
                                const SizedBox(height: 6),
                                Wrap(
                                  spacing: 6,
                                  children: [
                                    StatusPill(
                                      label: profile.protocol.shortLabel,
                                    ),
                                    StatusPill(label: profile.transport.label),
                                    if (unsupported > 0)
                                      StatusPill(
                                        label: '$unsupported 项不支持',
                                        accent: AppExtraColors.of(context)
                                            .warningContainer,
                                      ),
                                  ],
                                ),
                              ],
                            ),
                          ),
                          if (active)
                            Icon(Icons.check_circle_rounded,
                                color: scheme.primary),
                          PopupMenuButton<String>(
                            onSelected: (action) {
                              switch (action) {
                                case 'edit':
                                  app.openEditor(profile);
                                case 'delete':
                                  app.deleteProfile(profile.id);
                              }
                            },
                            itemBuilder: (context) => const [
                              PopupMenuItem(value: 'edit', child: Text('编辑')),
                              PopupMenuItem(value: 'delete', child: Text('删除')),
                            ],
                          ),
                        ],
                      ),
                    ),
                  );
                },
              ),
            ),
          ],
        );
      },
    );
  }
}