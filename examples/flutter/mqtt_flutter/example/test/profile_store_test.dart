import 'package:flutter_test/flutter_test.dart';
import 'package:mqtt_flutter_example/models/connection_profile.dart';
import 'package:mqtt_flutter_example/models/workbench_models.dart';
import 'package:mqtt_flutter_example/services/profile_store.dart';
import 'package:shared_preferences/shared_preferences.dart';

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  setUp(() {
    SharedPreferences.setMockInitialValues({});
  });

  test('load returns presets when empty', () async {
    final store = ProfileStore();
    final loaded = await store.load();
    expect(loaded.profiles, isNotEmpty);
    expect(loaded.profiles.first.name, 'Lab MQTT 3.1.1');
    expect(loaded.activeId, loaded.profiles.first.id);
  });

  test('save and load round-trip', () async {
    final store = ProfileStore();
    final profiles = ConnectionProfile.presets();
    final settings = AppSettings(memoryOnly: false, theme: ThemePreference.dark);
    await store.save(
      profiles: profiles,
      activeId: profiles[1].id,
      settings: settings,
    );
    final loaded = await store.load();
    expect(loaded.activeId, profiles[1].id);
    expect(loaded.settings.theme, ThemePreference.dark);
    expect(loaded.profiles.length, profiles.length);
  });

  test('memory-only mode skips persistence writes', () async {
    final store = ProfileStore();
    store.memoryOnly = true;
    final profiles = [
      ConnectionProfile(
        id: 'only',
        name: 'Memory',
        host: '127.0.0.1',
        port: 1883,
        clientId: 'm1',
      ),
    ];
    await store.save(
      profiles: profiles,
      activeId: 'only',
      settings: AppSettings(memoryOnly: true),
    );
    // Fresh store without memoryOnly should still see empty prefs → presets.
    final other = ProfileStore();
    final loaded = await other.load();
    expect(loaded.profiles.first.id, isNot('only'));
  });

  test('clear restores presets on next load', () async {
    final store = ProfileStore();
    await store.save(
      profiles: [
        ConnectionProfile(
          id: 'x',
          name: 'X',
          host: 'h',
          port: 1,
          clientId: 'c',
        ),
      ],
      activeId: 'x',
      settings: AppSettings(),
    );
    await store.clear();
    final loaded = await store.load();
    expect(loaded.profiles.first.name, 'Lab MQTT 3.1.1');
  });
}
