import 'package:flutter/material.dart';

import '../theme/app_colors.dart';
import '../theme/app_theme.dart';

class TonalSurface extends StatelessWidget {
  const TonalSurface({
    super.key,
    required this.child,
    this.color,
    this.padding,
    this.margin,
    this.radius = AppColors.radiusInput,
    this.onTap,
  });

  final Widget child;
  final Color? color;
  final EdgeInsetsGeometry? padding;
  final EdgeInsetsGeometry? margin;
  final double radius;
  final VoidCallback? onTap;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    final content = Container(
      margin: margin,
      padding: padding,
      decoration: BoxDecoration(
        color: color ?? scheme.surfaceContainerHigh,
        borderRadius: BorderRadius.circular(radius),
      ),
      child: child,
    );
    if (onTap == null) return content;
    return Material(
      color: Colors.transparent,
      child: InkWell(
        onTap: onTap,
        borderRadius: BorderRadius.circular(radius),
        child: content,
      ),
    );
  }
}

class SoftCard extends StatelessWidget {
  const SoftCard({
    super.key,
    required this.child,
    this.padding = const EdgeInsets.all(14),
    this.onTap,
  });

  final Widget child;
  final EdgeInsetsGeometry padding;
  final VoidCallback? onTap;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    final card = Container(
      width: double.infinity,
      padding: padding,
      decoration: BoxDecoration(
        color: scheme.surfaceContainerLowest,
        borderRadius: BorderRadius.circular(AppColors.radiusCard),
        boxShadow: [
          BoxShadow(
            color: Colors.black.withValues(alpha: 0.08),
            blurRadius: 18,
            offset: const Offset(0, 6),
          ),
        ],
      ),
      child: child,
    );
    if (onTap == null) return card;
    return Material(
      color: Colors.transparent,
      child: InkWell(
        onTap: onTap,
        borderRadius: BorderRadius.circular(AppColors.radiusCard),
        child: card,
      ),
    );
  }
}

class StatusPill extends StatelessWidget {
  const StatusPill({
    super.key,
    required this.label,
    this.emphasize = false,
    this.tertiary = false,
    this.warning = false,
    this.dense = true,
  });

  final String label;
  final bool emphasize;
  final bool tertiary;
  final bool warning;
  final bool dense;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    final extras = AppExtraColors.of(context);
    Color bg = scheme.surfaceContainerHigh;
    Color fg = scheme.onSurfaceVariant;
    if (emphasize) {
      bg = scheme.primaryContainer;
      fg = scheme.onPrimaryContainer;
    }
    if (tertiary) {
      bg = scheme.tertiaryContainer;
      fg = scheme.onTertiaryContainer;
    }
    if (warning) {
      bg = extras.warningContainer;
      fg = extras.onWarningContainer;
    }
    return Container(
      padding: EdgeInsets.symmetric(
        horizontal: dense ? 8 : 10,
        vertical: dense ? 3 : 5,
      ),
      decoration: BoxDecoration(
        color: bg,
        borderRadius: BorderRadius.circular(AppColors.radiusPill),
      ),
      child: Text(
        label,
        style: Theme.of(context).textTheme.labelSmall?.copyWith(
              color: fg,
              fontWeight: FontWeight.w600,
            ),
      ),
    );
  }
}

class SegmentedTonal<T> extends StatelessWidget {
  const SegmentedTonal({
    super.key,
    required this.values,
    required this.labels,
    required this.selected,
    required this.onChanged,
  });

  final List<T> values;
  final List<String> labels;
  final T selected;
  final ValueChanged<T> onChanged;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    return TonalSurface(
      padding: const EdgeInsets.all(4),
      radius: AppColors.radiusPill,
      child: Row(
        mainAxisSize: MainAxisSize.min,
        children: [
          for (var i = 0; i < values.length; i++)
            Flexible(
              child: _SegItem(
                label: labels[i],
                selected: values[i] == selected,
                onTap: () => onChanged(values[i]),
                selectedBg: scheme.primary,
                selectedFg: scheme.onPrimary,
                fg: scheme.onSurfaceVariant,
              ),
            ),
        ],
      ),
    );
  }
}

class _SegItem extends StatelessWidget {
  const _SegItem({
    required this.label,
    required this.selected,
    required this.onTap,
    required this.selectedBg,
    required this.selectedFg,
    required this.fg,
  });

  final String label;
  final bool selected;
  final VoidCallback onTap;
  final Color selectedBg;
  final Color selectedFg;
  final Color fg;

  @override
  Widget build(BuildContext context) {
    return Padding(
      padding: const EdgeInsets.symmetric(horizontal: 2),
      child: Material(
        color: selected ? selectedBg : Colors.transparent,
        borderRadius: BorderRadius.circular(AppColors.radiusPill),
        child: InkWell(
          onTap: onTap,
          borderRadius: BorderRadius.circular(AppColors.radiusPill),
          child: Padding(
            padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 8),
            child: Center(
              child: Text(
                label,
                style: Theme.of(context).textTheme.labelLarge?.copyWith(
                      color: selected ? selectedFg : fg,
                      fontWeight: FontWeight.w600,
                    ),
              ),
            ),
          ),
        ),
      ),
    );
  }
}

class PillTabs extends StatelessWidget {
  const PillTabs({
    super.key,
    required this.labels,
    required this.selectedIndex,
    required this.onSelected,
    this.badges = const [],
  });

  final List<String> labels;
  final int selectedIndex;
  final ValueChanged<int> onSelected;
  final List<int?> badges;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    return SingleChildScrollView(
      scrollDirection: Axis.horizontal,
      padding: const EdgeInsets.symmetric(horizontal: 12),
      child: Row(
        children: [
          for (var i = 0; i < labels.length; i++)
            Padding(
              padding: const EdgeInsets.only(right: 6),
              child: Material(
                color: i == selectedIndex
                    ? scheme.primaryContainer
                    : Colors.transparent,
                borderRadius: BorderRadius.circular(AppColors.radiusPill),
                child: InkWell(
                  onTap: () => onSelected(i),
                  borderRadius: BorderRadius.circular(AppColors.radiusPill),
                  child: Padding(
                    padding: const EdgeInsets.symmetric(
                      horizontal: 12,
                      vertical: 8,
                    ),
                    child: Row(
                      children: [
                        Text(
                          labels[i],
                          style:
                              Theme.of(context).textTheme.labelLarge?.copyWith(
                                    color: i == selectedIndex
                                        ? scheme.onPrimaryContainer
                                        : scheme.onSurfaceVariant,
                                    fontWeight: FontWeight.w600,
                                  ),
                        ),
                        if (i < badges.length &&
                            badges[i] != null &&
                            badges[i]! > 0) ...[
                          const SizedBox(width: 6),
                          Container(
                            width: 20,
                            height: 20,
                            alignment: Alignment.center,
                            decoration: BoxDecoration(
                              color: i == selectedIndex
                                  ? scheme.primary
                                  : scheme.surfaceContainerHighest,
                              shape: BoxShape.circle,
                            ),
                            child: Text(
                              '${badges[i]}',
                              style: TextStyle(
                                fontSize: 11,
                                fontWeight: FontWeight.w700,
                                color: i == selectedIndex
                                    ? scheme.onPrimary
                                    : scheme.onSurfaceVariant,
                              ),
                            ),
                          ),
                        ],
                      ],
                    ),
                  ),
                ),
              ),
            ),
        ],
      ),
    );
  }
}

class WarningBanner extends StatelessWidget {
  const WarningBanner({
    super.key,
    required this.message,
    this.actionLabel,
    this.actionEnabled = false,
    this.onAction,
  });

  final String message;
  final String? actionLabel;
  final bool actionEnabled;
  final VoidCallback? onAction;

  @override
  Widget build(BuildContext context) {
    final extras = AppExtraColors.of(context);
    return TonalSurface(
      color: extras.warningContainer,
      padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 10),
      radius: AppColors.radiusInput,
      child: Row(
        children: [
          Expanded(
            child: Text(
              message,
              style: TextStyle(
                color: extras.onWarningContainer,
                fontWeight: FontWeight.w600,
              ),
            ),
          ),
          if (actionLabel != null)
            FilledButton.tonal(
              onPressed: actionEnabled ? onAction : null,
              style: FilledButton.styleFrom(
                backgroundColor: Colors.white.withValues(alpha: 0.7),
                foregroundColor: extras.onWarningContainer
                    .withValues(alpha: actionEnabled ? 1 : 0.45),
              ),
              child: Text(actionLabel!),
            ),
        ],
      ),
    );
  }
}

class FieldHint extends StatelessWidget {
  const FieldHint({
    super.key,
    required this.message,
    this.warning = false,
  });

  final String message;
  final bool warning;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    final extras = AppExtraColors.of(context);
    return Padding(
      padding: const EdgeInsets.only(top: 6),
      child: TonalSurface(
        color: warning ? extras.warningContainer : scheme.errorContainer,
        padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 8),
        radius: AppColors.radiusSmall,
        child: Text(
          message,
          style: TextStyle(
            color: warning
                ? extras.onWarningContainer
                : scheme.onErrorContainer,
            fontSize: 12,
            fontWeight: FontWeight.w500,
          ),
        ),
      ),
    );
  }
}

String formatClock(DateTime ts) {
  String two(int n) => n.toString().padLeft(2, '0');
  return '${two(ts.hour)}:${two(ts.minute)}:${two(ts.second)}';
}

String formatBytes(int n) {
  if (n < 1024) return '$n B';
  return '${(n / 1024).toStringAsFixed(1)} KB';
}
