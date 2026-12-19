# Changelog

## 0.1.0

- 框架无关的核心实现：`Leader` / `CustomEventEmitter` 与类型导出；默认配置键名 `leader:default`。
- 修复续期失败后集群出现长「无 Leader 真空期」：弃权时先原子释放旧锁再重选，续期抛错先探测确认再决定是否丢位。
- 新增 fencing token（`leader:<key>:fence`，随每次续期单调递增），业务写操作携带 token 可拒绝旧 Leader 的写入；`getFenceToken()` 读取，释放锁时一并清除。
- `error` 事件载荷改为 `LeaderError`，带阶段码（`elect` / `renew` / `release` / `status`）与原始异常 `cause`。
- Redis 客户端类型放宽为 `RedisLike`（`get` / `set` / `eval`），事件名与 handler 签名编译期校验；运行时依赖降为零（移除 ioredis、uuid）。
- 新增 `renewRetryBaseDelay` 选项；`key` 空串校验。
- 提供 ESM / CommonJS 双产物与 `node:test` 单元测试（Mock Redis TTL 按真实时间衰减）。
