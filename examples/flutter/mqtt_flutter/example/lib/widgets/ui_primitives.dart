import 'package:flutter/material.dart';

import '../theme/app_colors.dart';
import '../theme/app_theme.dart';

class TonalCard extends StatelessWidget {
  const TonalCard({
    required this.child,
    this.padding = const EdgeInsets.all(14),
    this.margin,
    this.onTap,
    super.key,
  });

  final Widget child;
  final EdgeInsetsGeometry padding;
  final EdgeInsetsGeometry? margin;
  final VoidCallback? onTap;

  @override
  Widget build(BuildContext context) {
    final card = Card(
      margin: margin ?? EdgeInsets.zero,
      child: InkWell(
        onTap: onTap,
        borderRadius: BorderRadius.circular(AppColors.radiusCard),
        child: Padding(padding: padding, child: child),
      ),
    );
    return card;
  }
}

enum StatusPillTone { tonal, primary, tertiary, warning, custom }

class StatusPill extends StatelessWidget {
  const StatusPill({
    required this.label,
    this.tone = StatusPillTone.tonal,
    this.background,
    this.foreground,
    super.key,
  });

  final String label;
  final StatusPillTone tone;
  final Color? background;
  final Color? foreground;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    final extras = AppExtraColors.of(context);
    final Color bg;
    final Color fg;
    switch (tone) {
      case StatusPillTone.tonal:
        bg = background ?? scheme.surfaceContainerHigh;
        fg = foreground ?? scheme.onSurfaceVariant;
      case StatusPillTone.primary:
        bg = background ?? scheme.primaryContainer;
        fg = foreground ?? scheme.onPrimaryContainer;
      case StatusPillTone.tertiary:
        bg = background ?? scheme.tertiaryContainer;
        fg = foreground ?? scheme.onTertiaryContainer;
      case StatusPillTone.warning:
        bg = background ?? extras.warningContainer;
        fg = foreground ?? extras.onWarningContainer;
      case StatusPillTone.custom:
        bg = background ?? scheme.surfaceContainerHigh;
        fg = foreground ?? scheme.onSurfaceVariant;
    }
    return Material(
      color: bg,
      borderRadius: BorderRadius.circular(AppColors.radiusPill),
      child: Padding(
        padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 5),
        child: Text(
          label,
          style: Theme.of(context).textTheme.labelSmall?.copyWith(
                color: fg,
                fontWeight: FontWeight.w600,
              ),
        ),
      ),
    );
  }
}

class PillSegmentBar<T> extends StatelessWidget {
  const PillSegmentBar({
    required this.values,
    required this.selected,
    required this.labelOf,
    required this.onSelected,
    super.key,
  });

  final List<T> values;
  final T selected;
  final String Function(T value) labelOf;
  final ValueChanged<T> onSelected;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    return Material(
      color: scheme.surfaceContainerHigh,
      borderRadius: BorderRadius.circular(AppColors.radiusPill),
      child: Padding(
        padding: const EdgeInsets.all(4),
        child: Row(
          mainAxisSize: MainAxisSize.min,
          children: [
            for (final value in values)
              Padding(
                padding: const EdgeInsets.only(right: 4),
                child: _SegmentChip(
                  label: labelOf(value),
                  selected: value == selected,
                  onTap: () => onSelected(value),
                ),
              ),
          ],
        ),
      ),
    );
  }
}

class _SegmentChip extends StatelessWidget {
  const _SegmentChip({
    required this.label,
    required this.selected,
    required this.onTap,
  });

  final String label;
  final bool selected;
  final VoidCallback onTap;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    return Material(
      color: selected ? scheme.primary : Colors.transparent,
      borderRadius: BorderRadius.circular(AppColors.radiusPill),
      child: InkWell(
        onTap: onTap,
        borderRadius: BorderRadius.circular(AppColors.radiusPill),
        child: Padding(
          padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 8),
          child: Text(
            label,
            style: Theme.of(context).textTheme.labelLarge?.copyWith(
                  color: selected ? scheme.onPrimary : scheme.onSurface,
                  fontWeight: FontWeight.w600,
                ),
          ),
        ),
      ),
    );
  }
}

class MonoText extends StatelessWidget {
  const MonoText(
    this.text, {
    this.maxLines,
    this.overflow,
    this.style,
    super.key,
  });

  final String text;
  final int? maxLines;
  final TextOverflow? overflow;
  final TextStyle? style;

  @override
  Widget build(BuildContext context) {
  final base = Theme.of(context).textTheme.bodyMedium;
    return Text(
      text,
      maxLines: maxLines,
      overflow: overflow,
      style: (style ?? base)?.copyWith(
        fontFamily: AppTheme.monoFamily,
        fontFeatures: const [FontFeature.tabularFigures()],
      ),
    );
  }
}

class SectionTitle extends StatelessWidget {
  const SectionTitle(this.title, {super.key});

  final String title;

  @override
  Widget build(BuildContext context) {
    return Padding(
      padding: const EdgeInsets.only(bottom: 8, top: 4),
      child: Text(
        title,
        style: Theme.of(context).textTheme.titleSmall?.copyWith(
              fontWeight: FontWeight.w700,
            ),
      ),
    );
  }
}