import 'dart:typed_data';

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:mqtt_flutter_example/app.dart';
import 'package:mqtt_flutter_example/controllers/app_controller.dart';
import 'package:mqtt_flutter_example/models/connection_profile.dart';
import 'package:mqtt_flutter_example/models/workbench_models.dart';
import 'package:mqtt_flutter_example/services/profile_store.dart';
import 'package:mqtt_flutter_example/theme/app_colors.dart';
import 'package:rmqtt_flutter/rmqtt_flutter.dart';
import 'package:shared_preferences/shared_preferences.dart';

class _TestController extends AppController {
  _TestController() : super(store: ProfileStore());

  @override
  Future<void> bootstrap() async {
    profiles = ConnectionProfile.presets();
    activeProfileId = profiles.first.id;
    settings = AppSettings();
    ready = true;
    notifyListeners();
  }
}

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  setUp(() {
    SharedPreferences.setMockInitialValues({});
  });

  testWidgets('phone shell shows floating stadium nav labels', (tester) async {
    final controller = _TestController();
    await controller.bootstrap();
    await tester.pumpWidget(
      MediaQuery(
        data: const MediaQueryData(size: Size(390, 844)),
        child: MqttDemoApp(controller: controller),
      ),
    );
    await tester.pumpAndSettle();

    expect(find.text('工作台'), findsWidgets);
    expect(find.text('档案'), findsWidgets);
    expect(find.text('设置'), findsWidgets);
    expect(find.text('消息'), findsOneWidget);
    expect(find.text('订阅'), findsOneWidget);
  });

  testWidgets('tablet width shows sidebar new-profile action', (tester) async {
    final controller = _TestController();
    await controller.bootstrap();
    await tester.pumpWidget(
      MediaQuery(
        data: const MediaQueryData(size: Size(AppColors.tabletBreakpoint + 80, 900)),
        child: MqttDemoApp(controller: controller),
      ),
    );
    await tester.pumpAndSettle();

    expect(find.textContaining('新建档案'), findsOneWidget);
    expect(controller.nav, NavSection.workbench);
  });

  testWidgets('unsupported profile blocks connect and shows editor banner',
      (tester) async {
    final controller = _TestController();
    await controller.bootstrap();
    final unsupported =
        controller.profiles.firstWhere((p) => p.id == 'p-uns');
    controller.activeProfileId = unsupported.id;
    controller.openEditor(unsupported);

    await tester.pumpWidget(
      MediaQuery(
        data: const MediaQueryData(size: Size(390, 844)),
        child: MqttDemoApp(controller: controller),
      ),
    );
    await tester.pumpAndSettle();

    expect(find.text('编辑连接'), findsOneWidget);
    expect(find.textContaining('项不支持'), findsOneWidget);
    expect(find.text('无法连接'), findsOneWidget);
    expect(controller.unsupportedCount, greaterThanOrEqualTo(2));
  });

  testWidgets('messages tab filters by direction', (tester) async {
    final controller = _TestController();
    await controller.bootstrap();
    controller.messages.addAll([
      WorkbenchMessage(
        id: '1',
        direction: MessageDirection.inbound,
        topic: 'a/in',
        payload: Uint8List.fromList('{"ok":true}'.codeUnits),
        qos: MqttQos.atLeastOnce,
        retain: false,
        timestamp: DateTime(2026, 1, 1, 12, 0, 0),
        formatHint: PayloadFormat.json,
      ),
      WorkbenchMessage(
        id: '2',
        direction: MessageDirection.outbound,
        topic: 'a/out',
        payload: Uint8List.fromList('hi'.codeUnits),
        qos: MqttQos.atMostOnce,
        retain: true,
        timestamp: DateTime(2026, 1, 1, 12, 0, 1),
      ),
    ]);

    await tester.pumpWidget(
      MediaQuery(
        data: const MediaQueryData(size: Size(390, 844)),
        child: MqttDemoApp(controller: controller),
      ),
    );
    await tester.pumpAndSettle();

    expect(find.text('a/in'), findsOneWidget);
    expect(find.text('a/out'), findsOneWidget);

    controller.setMessageFilter(MessageFilter.inbound);
    await tester.pumpAndSettle();
    expect(find.text('a/in'), findsOneWidget);
    expect(find.text('a/out'), findsNothing);
  });
}
