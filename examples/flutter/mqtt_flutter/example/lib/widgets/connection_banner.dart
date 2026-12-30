import 'package:flutter/material.dart';

import '../theme/app_theme.dart';
import 'app_scope.dart';

class ConnectionBanner extends StatelessWidget {
  const ConnectionBanner({super.key});

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: AppScope.of(context),
      builder: (context, _) {
        final app = AppScope.of(context);
        final message = app.bannerMessage;
        if (message == null || message.isEmpty) {
          return const SizedBox.shrink();
        }
        final extras = AppExtraColors.of(context);
        final scheme = Theme.of(context).colorScheme;
        final unsupported = app.bannerUnsupported;
        final bg = unsupported
            ? extras.warningContainer
            : (app.bannerCode != null
                ? scheme.errorContainer
                : scheme.tertiaryContainer);
        final fg = unsupported
            ? extras.onWarningContainer
            : (app.bannerCode != null
                ? scheme.onErrorContainer
                : scheme.onTertiaryContainer);
        return Material(
          color: bg,
          child: Padding(
            padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 10),
            child: Row(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Icon(
                  unsupported
                      ? Icons.info_outline_rounded
                      : Icons.error_outline_rounded,
                  color: fg,
                  size: 20,
                ),
                const SizedBox(width: 10),
                Expanded(
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      if (app.bannerCode != null)
                        Text(
                          '错误 ${app.bannerCode}',
                          style: Theme.of(context)
                              .textTheme
                              .labelMedium
                              ?.copyWith(color: fg, fontWeight: FontWeight.w700),
                        ),
                      Text(
                        message,
                        style: Theme.of(context)
                            .textTheme
                            .bodyMedium
                            ?.copyWith(color: fg),
                      ),
                    ],
                  ),
                ),
                IconButton(
                  onPressed: app.clearBanner,
                  icon: Icon(Icons.close_rounded, color: fg, size: 20),
                  visualDensity: VisualDensity.compact,
                ),
              ],
            ),
          ),
        );
      },
    );
  }
}