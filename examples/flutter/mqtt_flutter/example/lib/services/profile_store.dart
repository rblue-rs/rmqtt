import 'dart:convert';

import 'package:shared_preferences/shared_preferences.dart';

import '../models/connection_profile.dart';
import '../models/workbench_models.dart';

class ProfileStore {
  ProfileStore({SharedPreferences? prefs}) : _prefs = prefs;

  static const _storageKey = 'rmqtt_client_ui_v2';

  SharedPreferences? _prefs;
  bool memoryOnly = false;

  Future<void> ensureReady() async {
    _prefs ??= await SharedPreferences.getInstance();
  }

  Future<({List<ConnectionProfile> profiles, String? activeId, AppSettings settings})>
      load() async {
    await ensureReady();
    final raw = _prefs?.getString(_storageKey);
    if (raw == null || raw.isEmpty) {
      final presets = ConnectionProfile.presets();
      return (
        profiles: presets,
        activeId: presets.first.id,
        settings: AppSettings(),
      );
    }
    try {
      final decoded = jsonDecode(raw) as Map<String, dynamic>;
      final list = (decoded['profiles'] as List<dynamic>? ?? [])
          .map((e) => ConnectionProfile.fromJson(e as Map<String, dynamic>))
          .toList();
      final profiles = list.isEmpty ? ConnectionProfile.presets() : list;
      final settingsRaw = decoded['settings'] as Map<String, dynamic>?;
      return (
        profiles: profiles,
        activeId: decoded['activeProfileId'] as String? ?? profiles.first.id,
        settings:
            settingsRaw == null ? AppSettings() : AppSettings.fromJson(settingsRaw),
      );
    } catch (_) {
      final presets = ConnectionProfile.presets();
      return (
        profiles: presets,
        activeId: presets.first.id,
        settings: AppSettings(),
      );
    }
  }

  Future<void> save({
    required List<ConnectionProfile> profiles,
    required String? activeId,
    required AppSettings settings,
  }) async {
    if (memoryOnly || settings.memoryOnly) return;
    await ensureReady();
    final payload = jsonEncode({
      'profiles': profiles.map((p) => p.toJson()).toList(),
      'activeProfileId': activeId,
      'settings': settings.toJson(),
    });
    await _prefs?.setString(_storageKey, payload);
  }

  Future<void> clear() async {
    await ensureReady();
    await _prefs?.remove(_storageKey);
  }
}
