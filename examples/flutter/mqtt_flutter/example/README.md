# rmqtt_flutter 企业客户端 Demo

Material 3 Expressive 企业级 MQTT 客户端演示，展示 `rmqtt_flutter` 的真实 API
边界（非最小骨架示例）。

## 运行

```sh
cd examples/flutter/mqtt_flutter/example
flutter pub get
flutter run
```

原生库需按父包 README 构建；连接真实 broker 前请配置本机档案。

## 能力诚实边界

- Keepalive 默认 `0`（关闭）
- TLS/WSS 始终校验证书链与主机名（无 skip-verify）
- MQTT 5 keepalive 0–4、Clean Start false、Will QoS 2 → Unsupported (6)
- 有限重连（默认关）；单活动会话；QoS 2 仅 `PUBCOMP` 确认
- 不承诺 Flutter Web 原生、真机 TLS 认证或 iOS 后台常驻

产品边界文案收口在「设置 → 关于与能力边界」。

## 测试

```sh
flutter analyze
flutter test
```
