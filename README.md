# redis-leader-ts

基于 Redis 的分布式 Leader 选举库（TypeScript，**框架无关**）：集群中同一时刻至多一个实例作为 Leader 执行特定任务，Leader 失联后其余实例自动接管。

> **语义先读**：本库是 **at-least-once** 语义——选主只保证「同一时刻至多一个实例自认为 Leader」，不保证任务恰好执行一次。要安全落地，需要 fencing token 把旧 Leader 的写挡在存储侧，并把任务本身的幂等做在业务里。详见[保证什么、不保证什么](#保证什么不保证什么)与[方案取舍](docs/problem-and-solution.md)。

## 解决什么问题

多实例部署的服务里，很多任务只需要一个实例执行：定时清理 / 对账 / 报表、发版后预热缓存、抢占式调度。如果每个实例都跑，就会重复发券、重复推送、重复扣减；而退化成「只在固定一台机器上关任务」又引入单点故障。

本库提供一个轻量的选举机制：集群中选出唯一 Leader 执行这类任务，Leader 失联后其余实例自动接管。基于 Redis（多数项目已有），不引入新的协调组件；配合单调递增的 fencing token（业务写操作携带 token、存储侧只接受更大 token），即使出现短暂双主也能挡住旧 Leader 的写。

更完整的场景分析、方案取舍与语义边界见[解决什么问题、方案如何取舍](docs/problem-and-solution.md)；实现细节见[工作原理与生命周期](docs/internals.md)。

## 特性

- 基于 Redis `SET NX PX` 的分布式锁，零新增组件
- 自动续期：一条 Lua 原子完成「比对持有者 → 续期锁 → 递增 fencing token」；续期失败先探测确认再弃权，通信抖动不误切
- **弃权即释放旧锁**：重新选举不会被自己残留的锁挡住（避免无 Leader 真空期）
- **Fencing token**：每次续期单调递增，业务可据此拒绝旧 Leader 的写入，防双主写坏数据
- 事件驱动（`elected` / `revoked` / `error`），error 带阶段码（`elect` / `renew` / `release` / `status`）
- 退避重试带随机抖动；可注入任意兼容 `get` / `set` / `eval` 的 Redis 客户端
- **零运行时依赖**（仅用 Node 内置模块）；内置 Mock Redis 的单元测试，无需真实 Redis

## 兼容性

| 项 | 版本 | 说明 |
|----|------|------|
| Node.js | >= 18.19 | 必需 |
| Redis | >= 2.6.12 | 需要 `SET ... PX NX` 与 Lua `EVAL` |
| Redis 客户端 | 任意实现 `get` / `set` / `eval` 的对象 | ioredis 可直接注入，也可换成其他客户端或 mock |

> 尚未发布到 npm，当前通过 GitHub 安装或直接引用源码：
>
> ```bash
> npm i github:bubao/redis-leader-ts
> ```

## 快速开始

```js
import { Leader } from 'redis-leader-ts';
import { Redis } from 'ioredis';

const redis = new Redis({ host: '127.0.0.1', port: 6379 });

const leader = new Leader(redis, {
  ttl: 10000,            // 锁过期时间（毫秒）
  wait: 1000,            // 落选后的重试间隔
  key: 'order-cleanup',  // 锁命名空间，最终键为 leader:order-cleanup
});

leader.on('elected', () => { /* 启动只应由单实例执行的定时任务 */ });
leader.on('revoked',  () => { /* 停止这些任务，避免与新 Leader 重叠 */ });
leader.on('error', err => { /* err.code 区分阶段：elect / renew / release / status */ });

await leader.start();

// 可选的低频校验（事件驱动足够时不必每轮都查）
if (await leader.isLeader()) {
  // ...
}

// 优雅退出：先释放锁，再关 Redis
await leader.stop();
await redis.quit();
```

## Fencing token：挡住旧 Leader 的写

TTL 锁无法瞬间感知「锁已易主」：旧 Leader 可能在网络分区恢复前继续执行任务。本库在每次成功续期时维护一个**单调递增**的 fencing token（存于 `leader:<key>:fence`，与锁同寿命）：

```js
leader.on('elected', async () => {
  // 每个关键写操作都把当前 token 一并落库，
  // 存储侧只接受更大 token 的写入（如：UPDATE ... WHERE fence_token < ?）
  const token = await leader.getFenceToken(); // number | null
});
```

- `getFenceToken()` 返回当前 token；不是 Leader / key 不存在 / Redis 出错时返回 `null`（出错会触发 `error`）。
- token 从当选时的 `0` 开始，每次续期 +1；释放锁时一并删除。
- **它只能防止「旧 Leader 的写生效」，不能替代任务幂等**：写操作仍需幂等设计。
- **它的保护范围仅限「会比对 token 的资源写」**：若任务动作是发消息、调第三方接口这类不做校验的副作用，token 拦不住旧 Leader。此类任务必须在业务侧另配幂等键 / 去重记录（如任务表状态机：`UPDATE jobs SET status = 'done' WHERE id = :id AND status != 'done'`，影响行数为 0 即已执行过；或用唯一约束），否则重复执行无法避免。

## 在常见框架里接入

核心只有一步：把 `start()` / `stop()` 挂到框架的生命周期上。

**Express / 裸进程**

```js
import http from 'node:http';
import { Leader } from 'redis-leader-ts';
import { Redis } from 'ioredis';

const redis = new Redis(process.env.REDIS_URL);
const leader = new Leader(redis);

const server = http.createServer((req, res) => { res.end('ok'); });
server.listen(3000);

await leader.start();

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, async () => {
    await leader.stop();
    await redis.quit();
    server.close(() => process.exit(0));
  });
}
```

**Fastify**

```js
import Fastify from 'fastify';
import { Leader } from 'redis-leader-ts';
import { Redis } from 'ioredis';

const app = Fastify();
const redis = new Redis(process.env.REDIS_URL);
const leader = new Leader(redis);

await leader.start();
app.addHook('onClose', async () => {
  await leader.stop();
  await redis.quit();
});

await app.listen({ port: 3000 });
```

**Koa**

```js
import Koa from 'koa';
import { Leader } from 'redis-leader-ts';
import { Redis } from 'ioredis';

const app = new Koa();
const redis = new Redis(process.env.REDIS_URL);
const leader = new Leader(redis);

await leader.start();
app.on('error', err => leader.emit('error', err));

const server = app.listen(3000);
for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, async () => {
    await leader.stop();
    await redis.quit();
    server.close(() => process.exit(0));
  });
}
```

**NestJS（注册成 Provider）**

```ts
import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Redis } from 'ioredis';
import { Leader } from 'redis-leader-ts';

@Injectable()
export class LeaderService implements OnModuleInit, OnModuleDestroy {
  private readonly leader: Leader;

  constructor(private readonly redis: Redis) {
    this.leader = new Leader(this.redis, { ttl: 10_000, key: 'demo' });
    this.leader.on('elected', () => console.log('became leader'));
    this.leader.on('revoked', () => console.log('lost leadership'));
  }

  async onModuleInit() { await this.leader.start(); }
  async onModuleDestroy() { await this.leader.stop(); }

  isLeader() { return this.leader.isLeader(); }
}
```

**Hono / Bun**：与「裸进程」写法相同，直接 `new Leader(...)` 后在入口 `start()`、进程信号里 `stop()`。

## API

### `new Leader(redis, options?)`

| 参数 | 类型 | 说明 |
|------|------|------|
| `redis` | `RedisLike`（`get` / `set` / `eval`） | 必须提供；ioredis 或任何兼容对象均可 |

### `options`

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `ttl` | `number` | `10000` | 锁过期时间（毫秒），必须 > 0 |
| `wait` | `number` | `1000` | 落选后的重试间隔（毫秒），必须 > 0 |
| `key` | `string` | `'default'` | 锁命名空间，非空；最终键为 `leader:<key>` |
| `renewFactor` | `number` | `0.5` | 续期因子（0-1），续期间隔 = `max(100, ttl × renewFactor)` |
| `maxRenewRetries` | `number` | `3` | 续期连续失败后放弃 Leadership 的重试次数 |
| `renewRetryBaseDelay` | `number` | `100` | 续期重试基础退避（毫秒），第 n 次等待 `base × 2^(n-1)`，上限 2000ms |

### 方法

- `start(): Promise<void>` — 参与选举；重复调用是空操作
- `stop(): Promise<void>` — 停止选举并原子释放自己持有的锁与 fencing token
- `isLeader(): Promise<boolean>` — 查询当前实例是否持有锁；Redis 出错时返回 `false` 并触发 `error`
- `getFenceToken(): Promise<number | null>` — 读取当前 fencing token；非 Leader / key 不存在 / 出错时返回 `null`

### 事件

- `elected` — 当选 Leader
- `revoked` — 失去 Leader 身份（主动 `stop` 或被接管），触发前会先原子释放仍归自己的锁
- `error(error: LeaderError)` — 抢锁 / 续期 / 释放 / 状态查询失败；`error.code` 为 `'elect' | 'renew' | 'release' | 'status'`，原始异常在 `error.cause`

事件方法来自 `CustomEventEmitter`：`on` / `once` / `off` / `removeAllListeners` / `listenerCount` / `eventNames`（泛型约束，事件名拼错会在编译期报错）。

## 保证什么、不保证什么

保证：

- 同一时刻至多一个实例自认为 Leader
- Leader 故障或失联时，锁在 `ttl` 后过期，其他实例重新选举
- 续期失败先二次探测：通信抖动不会轻易丢位；确实丢位时**先释放旧锁再重选**，不会因自己的残留锁出现长真空期
- 续期与释放通过 Lua 脚本原子完成，只会操作自己持有的锁

不保证：

- **任务幂等性**：从 Leader 丢失 Leadership 到业务感知之间存在窗口。fencing token 可以把「旧 Leader 的写」挡在存储侧，但任务本身仍需幂等（唯一键 / 乐观锁 / 执行态）
- **Redis 主从切换丢锁**：单点 Redis + 异步复制下，master 宕机可能丢失锁而出现短暂双主；fencing token 是兜底手段。更高要求见下方选型
- **任务分片与负载均衡**：本库只负责「选一个」，不负责把任务分散到多个实例

想要更强保证（CP 协调服务、消息队列、不新增组件的加固组合）的选型与取舍，见[解决什么问题、方案如何取舍](docs/problem-and-solution.md)。

## 开发与测试

```bash
npm install
npm run lint    # oxlint（Rust 实现，毫秒级）
npm run build   # tsc 输出 ESM + CommonJS 双产物到 dist/
npm test        # node:test + tsx；内置 Mock Redis，TTL 按真实时间衰减
npm run ci      # lint + build + test
```

测试覆盖选举与落选退避、续期成功 / 失败 / 重试耗尽、确定性丢锁判定与抖动自愈、故障转移、fencing token 递增与释放清理，以及关键命令序列（如「续期返回 0 时不产生额外 GET 往返」「仅在续期抛错时才探测」）。

## License

[MIT](LICENSE)
