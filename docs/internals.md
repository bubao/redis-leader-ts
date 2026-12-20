# 工作原理、生命周期与项目结构

## 项目结构

```
src/
├── index.ts                 # 包主入口：导出 Leader、类型与 CustomEventEmitter
└── lib/
    ├── leader.ts            # Leader 选举核心（抢锁 / 续期 / fencing / 退避 / 事件状态机）
    └── event-emitter.ts     # 事件发射器（on / once / off / listenerCount，泛型约束）

test/
└── leader.test.ts           # Leader 单元测试（内置 Mock Redis，TTL 按真实时间衰减）

docs/
├── problem-and-solution.md  # 方案取舍与语义边界
└── internals.md             # 本文
```

库本身零运行时依赖：调用方负责创建 Redis 客户端，并在自己的生命周期里调用 `start()` / `stop()`。

## 集群拓扑

```mermaid
flowchart LR
    A["实例 A"] --> R[("Redis 锁 leader:&lt;key&gt;")]
    B["实例 B"] --> R
    C["实例 C"] --> R
```

每个命名空间在 Redis 中占用两个键：`leader:<key>`（锁本体，value 为持有者 id，带 TTL）与 `leader:<key>:fence`（fencing token，与锁同寿命）。两个键永远成对操作，因此任何时刻都能从 fence 读出「当前持有者第几代」。

## 选举与续期时序

```mermaid
sequenceDiagram
    participant L as Leader 实例
    participant F as Follower 实例
    participant R as Redis

    Note over L,F: 启动阶段
    L->>R: SET leader:key id PX ttl NX
    R-->>L: OK，抢锁成功（初始化 fence=0）
    Note over L: 触发 elected，启动定时续期
    F->>R: SET leader:key id PX ttl NX
    R-->>F: null，抢锁失败
    Note over F: 退避后重试（带抖动）

    loop 每隔 max(100, ttl × renewFactor)
        L->>R: EVAL 比对 id -> PEXPIRE + INCR fence + PEXPIRE fence
        R-->>L: 返回新 fencing token（单调递增）
    end

    alt 续期返回 0（脚本内已比对：锁已被他人持有）
        Note over L: 无需额外 GET；先原子释放仍归自己的残留，再 revoked 重新参与选举
    else 续期抛错且二次探测确认丢锁
        L->>R: GET 探测（probeStillMine）
        R--xL: 探测失败/已易主
        Note over L: 弃权：释放旧锁 -> revoked -> 重新选举
    else 续期抛错但探测发现锁仍在自己手里
        Note over L: 判定为通信抖动，保留 Leadership，重排续期
    end

    Note over L: 应用关闭（调用 stop()）
    L->>R: EVAL 比对 id -> DEL 锁 + DEL fence
    R-->>L: 释放成功，触发 revoked
```

## 状态流转

```mermaid
stateDiagram-v2
    [*] --> Follower: new Leader(redis)
    Follower --> Leader: start() 抢锁成功（elected）
    Leader --> Leader: 续期成功（token 递增）
    Leader --> Leader: 续期抛错但探测确认锁仍在（抖动自愈）
    Leader --> Follower: 续期失败弃权（先释放旧锁，revoked）
    Leader --> Follower: stop() 主动释放（revoked）
    Follower --> Leader: 退避后抢锁成功
    Leader --> [*]: 应用退出
```

## 流程要点

1. **抢锁**：所有实例 `start()` 时通过 `SET key id PX ttl NX` 竞争分布式锁；成功后初始化 `fence=0`（该步失败可容忍——首次续期的 `INCR` 会自愈）
2. **当选**：竞争成功者成为 Leader，定时用一条 Lua 原子完成「比对 id → PEXPIRE 锁 → INCR fence → PEXPIRE fence」，返回值即新 token；续期间隔 `max(100, ttl × renewFactor)`
3. **等待**：未成功者按固定间隔加随机抖动重试（错误场景为指数退避，同样带抖动）
4. **故障转移**：Leader 故障时锁自动过期，其他实例感知后重新选举
5. **确定性丢锁零额外往返**：续期脚本内部已做持有者比对，返回 0 即确定锁已易主，直接走弃权；只有续期调用本身抛错（网络 / Redis 异常）时才发 `GET` 二次探测——探测成功视为通信抖动，保留 Leadership 并重排续期，避免频繁切换
6. **弃权即释放**：确实丢失 Leadership 时先用 Lua 原子释放仍归自己的锁与 token，再 `revoked` 并重选——避免被自己的残留锁挡到 TTL 过期而出现无 Leader 真空期
7. **优雅退出**：调用 `stop()` 停止选举并释放锁与 token；若客户端由使用方创建，由其自行关闭连接

对应地，测试中有两条命令序列断言把上述行为钉死：续期返回 0 时不再产生任何 `GET` 调用；只有注入 `EVAL` 异常时才观察到探测用的 `GET`。

## 接入生命周期建议

- **启动**：在应用完成端口监听、依赖就绪之后调用 `await leader.start()`；Redis 不可达不会抛错阻塞启动，而是进入指数退避重试
- **运行**：以 `elected` / `revoked` 事件驱动任务的启停；关键写操作前用 `getFenceToken()` 取当前 token 一并落库；`isLeader()` 只做低频校验用，不必每轮轮询
- **关闭**：先 `await leader.stop()` 释放锁，再关闭 Redis 连接和其他资源；顺序反了会导致释放锁失败（锁只能等 TTL 过期）
- **停顿即风险**：进程长时间停顿（GC、事件循环阻塞、机器休眠）超过 `ttl` 就会丢锁，这正是 fencing token 存在的原因——持锁实例可能「回来继续干活」，而存储侧的 token 校验是拦住它的唯一一道闸
