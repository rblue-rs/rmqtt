import 'package:flutter/material.dart';

/// Fixed rblue brand tokens (non-Dynamic Color), aligned with handoff.
abstract final class AppColors {
  static const Color brandSource = Color(0xFF6555CE);
  static const Color tertiarySource = Color(0xFFB7D86B);

  static const Color lightPrimary = Color(0xFF5B4BC4);
  static const Color lightOnPrimary = Color(0xFFFFFFFF);
  static const Color lightPrimaryContainer = Color(0xFFE5DEFF);
  static const Color lightOnPrimaryContainer = Color(0xFF180065);

  static const Color lightTertiary = Color(0xFF4D6700);
  static const Color lightOnTertiary = Color(0xFFFFFFFF);
  static const Color lightTertiaryContainer = Color(0xFFCDEF7F);
  static const Color lightOnTertiaryContainer = Color(0xFF151F00);

  static const Color lightError = Color(0xFFBA1A1A);
  static const Color lightErrorContainer = Color(0xFFFFDAD6);
  static const Color lightOnErrorContainer = Color(0xFF410002);

  static const Color lightWarning = Color(0xFF855400);
  static const Color lightWarningContainer = Color(0xFFFFDDB0);
  static const Color lightOnWarningContainer = Color(0xFF2B1700);

  static const Color lightSurface = Color(0xFFF3F1F9);
  static const Color lightSurfaceLow = Color(0xFFF3F1F9);
  static const Color lightSurfaceCard = Color(0xFFFFFFFF);
  static const Color lightSurfaceHigh = Color(0xFFE8E5F2);
  static const Color lightSurfaceHighest = Color(0xFFDFDBEC);
  static const Color lightOnSurface = Color(0xFF1C1B1F);
  static const Color lightOnSurfaceVariant = Color(0xFF47464F);

  static const Color darkPrimary = Color(0xFFC7BFFF);
  static const Color darkOnPrimary = Color(0xFF2F1B7A);
  static const Color darkPrimaryContainer = Color(0xFF4330AB);
  static const Color darkOnPrimaryContainer = Color(0xFFE5DEFF);

  static const Color darkTertiary = Color(0xFFB2D266);
  static const Color darkOnTertiary = Color(0xFF283500);
  static const Color darkTertiaryContainer = Color(0xFF394D00);
  static const Color darkOnTertiaryContainer = Color(0xFFCDEF7F);

  static const Color darkError = Color(0xFFFFB4AB);
  static const Color darkErrorContainer = Color(0xFF93000A);
  static const Color darkOnErrorContainer = Color(0xFFFFDAD6);

  static const Color darkWarning = Color(0xFFFFB95C);
  static const Color darkWarningContainer = Color(0xFF653E00);
  static const Color darkOnWarningContainer = Color(0xFFFFDDB0);

  static const Color darkSurface = Color(0xFF111117);
  static const Color darkSidebar = Color(0xFF171720);
  static const Color darkSurfaceCard = Color(0xFF1E1E29);
  static const Color darkSurfaceHigh = Color(0xFF282836);
  static const Color darkOnSurface = Color(0xFFE6E1E5);
  static const Color darkOnSurfaceVariant = Color(0xFFC9C5D0);

  static const double tabletBreakpoint = 684;
  static const double sidebarWidth = 268;
  static const double radiusCard = 20;
  static const double radiusInput = 16;
  static const double radiusSmall = 12;
  static const double radiusPill = 999;
}
