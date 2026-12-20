import assert from 'node:assert';
import { describe, it, beforeEach, afterEach } from 'node:test';
import { Leader } from '../src/lib/leader.js';
import type { LeaderOptions } from '../src/lib/leader.js';

/** 轮询等待条件成立，避免时序用例 flaky */
async function waitFor(cond: () => boolean, timeout = 2000): Promise<boolean> {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (cond()) return true;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  return cond();
}

/**
 * Mock Redis 客户端 — 模拟 Leader 选举所需的 Redis 操作。
 * TTL 基于真实时间衰减（expiresAt = Date.now() + ttl），可覆盖「锁自然过期」场景。
 */
class MockRedis {
  private data: Map<string, { value: string; expiresAt: number }> = new Map();

  /** eval 调用计数器 */
  evalCallCount = 0;
  /** 下一次 eval 是否失败（用于模拟瞬时错误） */
  failNextEval = false;
  /** 连续 eval 失败次数 */
  evalFailCount = 0;
  /** set 调用计数器 */
  setCallCount = 0;
  /** get 方法被调用次数 */
  getCallCount = 0;
  /** 是否让 get 方法抛错 */
  failGet = false;

  private alive(key: string): boolean {
    const entry = this.data.get(key);
    return !!entry && entry.expiresAt > Date.now();
  }

  async set(key: string, value: string, ...args: any[]): Promise<string | null> {
    this.setCallCount++;
    const pxIndex = args.indexOf('PX');
    const nxIndex = args.indexOf('NX');

    // NX: 仅当 key 不存在（或已过期）时才设置
    if (nxIndex !== -1 && this.alive(key)) {
      return null;
    }

    const ttl = pxIndex !== -1 ? parseInt(args[pxIndex + 1], 10) : -1;
    this.data.set(key, {
      value,
      expiresAt: ttl > 0 ? Date.now() + ttl : Number.POSITIVE_INFINITY,
    });
    return 'OK';
  }

  async get(key: string): Promise<string | null> {
    this.getCallCount++;
    if (this.failGet) {
      throw new Error('Redis connection lost');
    }
    return this.alive(key) ? this.data.get(key)!.value : null;
  }

  async eval(_script: string, _numKeys: number, ...args: any[]): Promise<number> {
    this.evalCallCount++;

    if (this.failNextEval) {
      this.failNextEval = false;
      throw new Error('Redis eval error');
    }

    if (this.evalFailCount > 0) {
      this.evalFailCount--;
      throw new Error('Redis eval error');
    }

    // Leader 的 Lua 调用签名：eval(script, 2, key, fenceKey, id, ttl)
    const key = args[0];
    const fenceKey = args[1];
    const id = args[2];
    const ttl = parseInt(args[3], 10);
    const entry = this.data.get(key);

    // 续期脚本（含 INCR fencing token）
    if (_script.includes('INCR')) {
      if (!this.alive(key) || entry!.value !== id) return 0;
      entry!.expiresAt = Date.now() + ttl;
      const fenceEntry = this.data.get(fenceKey);
      const next = (fenceEntry ? parseInt(fenceEntry.value, 10) : 0) + 1;
      this.data.set(fenceKey, { value: String(next), expiresAt: Date.now() + ttl });
      return next;
    }

    // 释放脚本（含 DEL）
    if (_script.includes('DEL')) {
      if (!this.alive(key) || entry!.value !== id) return 0;
      this.data.delete(key);
      this.data.delete(fenceKey);
      return 1;
    }

    return 0;
  }

  async quit(): Promise<void> {
    // no-op
  }

  // ---- 辅助方法 ----

  has(key: string): boolean {
    return this.alive(key);
  }

  getValue(key: string): string | null {
    return this.alive(key) ? this.data.get(key)!.value : null;
  }

  delete(key: string): void {
    this.data.delete(key);
  }

  clear(): void {
    this.data.clear();
  }

  /** 模拟锁被其他实例获取 */
  overwrite(key: string, value: string, pttl: number): void {
    this.data.set(key, { value, expiresAt: Date.now() + pttl });
  }
}

describe('Leader', () => {
  let mockRedis: MockRedis;
  let leader: Leader | null = null;

  const defaultOptions: LeaderOptions = {
    ttl: 500,
    wait: 100,
    key: 'test',
    renewFactor: 0.5,
    maxRenewRetries: 3,
  };

  beforeEach(() => {
    mockRedis = new MockRedis();
    leader = null;
  });

  afterEach(async () => {
    if (leader) {
      await leader.stop();
      leader = null;
    }
  });

  describe('constructor', () => {
    it('should create Leader with default options', () => {
      const l = new Leader(mockRedis as any);
      assert.ok(l);
      assert.equal(l.listenerCount(), 0);
    });

    it('should merge custom options with defaults', () => {
      const l = new Leader(mockRedis as any, { ttl: 2000 });
      assert.ok(l);
    });

    it('should throw when ttl <= 0', () => {
      assert.throws(() => new Leader(mockRedis as any, { ttl: 0 }));
      assert.throws(() => new Leader(mockRedis as any, { ttl: -1 }));
    });

    it('should throw when wait <= 0', () => {
      assert.throws(() => new Leader(mockRedis as any, { wait: 0 }));
      assert.throws(() => new Leader(mockRedis as any, { wait: -1 }));
    });

    it('should throw when renewFactor is out of range', () => {
      assert.throws(() => new Leader(mockRedis as any, { renewFactor: 0 }));
      assert.throws(() => new Leader(mockRedis as any, { renewFactor: 1 }));
      assert.throws(() => new Leader(mockRedis as any, { renewFactor: -0.5 }));
      assert.throws(() => new Leader(mockRedis as any, { renewFactor: 1.5 }));
    });

    it('should throw when maxRenewRetries <= 0', () => {
      assert.throws(() => new Leader(mockRedis as any, { maxRenewRetries: 0 }));
    });

    it('should throw when renewRetryBaseDelay <= 0', () => {
      assert.throws(() => new Leader(mockRedis as any, { renewRetryBaseDelay: 0 }));
      assert.throws(() => new Leader(mockRedis as any, { renewRetryBaseDelay: -1 }));
    });

    it('should throw when key is empty', () => {
      assert.throws(() => new Leader(mockRedis as any, { key: '' }));
    });

    it('should throw when redis is null', () => {
      assert.throws(() => new Leader(null as any));
    });
  });

  describe('start()', () => {
    it('should elect self as leader when lock is available', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      let elected = false;
      leader.on('elected', () => { elected = true; });

      await leader.start();

      assert.equal(elected, true);
      assert.equal(await leader.isLeader(), true);
    });

    it('should not become leader when lock is already taken', async () => {
      // 预设其他实例持有锁
      mockRedis.overwrite('leader:test', 'other-instance-id', 10000);

      leader = new Leader(mockRedis as any, defaultOptions);
      let elected = false;
      leader.on('elected', () => { elected = true; });

      await leader.start();

      assert.equal(elected, false);
      assert.equal(await leader.isLeader(), false);
    });

    it('should be idempotent', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();
      await leader.start(); // 第二次调用应为空操作

      assert.equal(await leader.isLeader(), true);
    });

    it('should re-elect after stop and start again', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();
      assert.equal(await leader.isLeader(), true);

      await leader.stop();
      assert.equal(await leader.isLeader(), false);

      // 再次启动应重新当选
      await leader.start();
      assert.equal(await leader.isLeader(), true);
    });
  });

  describe('stop()', () => {
    it('should release lock and emit revoked event', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      let revoked = false;
      leader.on('revoked', () => { revoked = true; });

      await leader.stop();

      assert.equal(revoked, true);
      assert.equal(await leader.isLeader(), false);
      assert.equal(mockRedis.has('leader:test'), false);
      assert.equal(mockRedis.has('leader:test:fence'), false);
    });

    it('should be safe to call stop when not running', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.stop(); // 不应抛出异常
    });

    it('should not release others lock', async () => {
      mockRedis.overwrite('leader:test', 'other-instance-id', 10000);

      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      await leader.stop();

      // 其他实例的锁应仍然存在
      assert.equal(mockRedis.has('leader:test'), true);
    });

    it('should not emit revoked twice', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      let revokedCount = 0;
      leader.on('revoked', () => { revokedCount++; });

      await leader.stop();
      await (leader as any).handleLeadershipLoss();

      assert.equal(revokedCount, 1);
    });
  });

  describe('isLeader()', () => {
    it('should return true when holding the lock', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();
      assert.equal(await leader.isLeader(), true);
    });

    it('should return false when not holding the lock', async () => {
      mockRedis.overwrite('leader:test', 'other-instance-id', 10000);
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();
      assert.equal(await leader.isLeader(), false);
    });

    it('should return false on redis error', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      // 使 get 失败
      mockRedis.failGet = true;

      const result = await leader.isLeader();
      assert.equal(result, false);
    });
  });

  describe('fencing token', () => {
    it('should start at 0 and increase monotonically with each renewal', async () => {
      leader = new Leader(mockRedis as any, { ...defaultOptions, ttl: 300 });
      await leader.start();

      assert.equal(await leader.getFenceToken(), 0);

      // 等待至少两次续期（interval = 300 × 0.5 = 150ms）
      await new Promise(resolve => setTimeout(resolve, 400));

      const token = await leader.getFenceToken();
      assert.ok(token !== null && token >= 2, `expected token >= 2, got ${String(token)}`);
    });

    it('should be null after stop (released with the lock)', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();
      await new Promise(resolve => setTimeout(resolve, 300));

      await leader.stop();

      assert.equal(await leader.getFenceToken(), null);
    });

    it('should return null on redis error', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      mockRedis.failGet = true;
      assert.equal(await leader.getFenceToken(), null);
    });

    it('should self-heal when fence key initialization fails', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);

      // 第 1 次 set 是锁本身，第 2 次是 fence 初始化；后者注入失败应被忽略
      const originalSet = mockRedis.set.bind(mockRedis) as (...args: any[]) => Promise<string | null>;
      let callCount = 0;
      mockRedis.set = async (...args: any[]) => {
        callCount++;
        if (callCount === 2) throw new Error('fence init failed');
        return originalSet(...args);
      };

      let elected = false;
      leader.on('elected', () => { elected = true; });

      await leader.start();

      assert.equal(elected, true);
      // 初始化失败后 token 不存在；首次续期 INCR 自愈为 1
      assert.equal(await leader.getFenceToken(), null);
      const token = await (leader as any).renewLockWithRetry();
      assert.ok(token >= 1);
      assert.equal(await leader.getFenceToken(), token);
    });
  });

  describe('events', () => {
    it('should emit error when redis set fails', async () => {
      const originalSet = mockRedis.set.bind(mockRedis) as (...args: any[]) => Promise<string | null>;
      let callCount = 0;
      mockRedis.set = async (...args: any[]) => {
        callCount++;
        if (callCount === 1) {
          throw new Error('Redis connection error');
        }
        return originalSet(...args);
      };

      leader = new Leader(mockRedis as any, defaultOptions);
      let errorReceived = false;
      let errorCode: string | null = null;
      leader.on('error', err => { errorReceived = true; errorCode = err.code; });

      await leader.start();

      // 第一次 set 失败，会 emit error，然后重试成功
      assert.equal(errorReceived, true);
      assert.equal(errorCode, 'elect');
    });

    it('should emit elected and revoked events in order', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      const events: string[] = [];
      leader.on('elected', () => events.push('elected'));
      leader.on('revoked', () => events.push('revoked'));

      await leader.start();
      await leader.stop();

      assert.deepEqual(events, [ 'elected', 'revoked' ]);
    });

    it('should support once listener', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      let electedCount = 0;
      leader.once('elected', () => { electedCount++; });

      await leader.start();

      assert.equal(electedCount, 1);
      // 再次触发不应计数（因为源码中 once 包装器会移除自身）
      leader.emit('elected');
      assert.equal(electedCount, 1);
    });

    it('should support off listener', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      let electedCount = 0;
      const handler = () => { electedCount++; };

      leader.on('elected', handler);
      leader.off('elected', handler);

      await leader.start();

      assert.equal(electedCount, 0);
    });
  });

  describe('renewLockWithRetry()', () => {
    it('should renew lock successfully and return a token', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      const countBefore = mockRedis.evalCallCount;
      const token = await (leader as any).renewLockWithRetry();

      assert.ok(token > 0);
      assert.equal(mockRedis.evalCallCount, countBefore + 1);
    });

    it('should return 0 when lock is taken by others', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      // 模拟锁被其他实例获取
      mockRedis.overwrite('leader:test', 'other-instance-id', 10000);

      const result = await (leader as any).renewLockWithRetry();

      assert.equal(result, 0);
    });

    it('should retry on transient error and succeed', async () => {
      leader = new Leader(mockRedis as any, { ...defaultOptions, maxRenewRetries: 3 });
      await leader.start();

      // 第一次 eval 失败，第二次成功
      const countBefore = mockRedis.evalCallCount;
      mockRedis.failNextEval = true;

      const token = await (leader as any).renewLockWithRetry();

      assert.ok(token > 0);
      assert.equal(mockRedis.evalCallCount, countBefore + 2);
    });

    it('should throw after max retries exhausted', async () => {
      leader = new Leader(mockRedis as any, { ...defaultOptions, maxRenewRetries: 2 });
      await leader.start();

      // 所有 eval 调用都失败
      mockRedis.evalFailCount = 10;

      let error: Error | null = null;
      try {
        await (leader as any).renewLockWithRetry();
      } catch (err) {
        error = err as Error;
      }

      assert.ok(error);
      assert.ok(error.message.includes('Redis eval error'));
    });

    it('should not retry when lock is taken (result === 0)', async () => {
      leader = new Leader(mockRedis as any, { ...defaultOptions, maxRenewRetries: 3 });
      await leader.start();

      // 锁被其他实例获取
      mockRedis.overwrite('leader:test', 'other-instance-id', 10000);
      const countBefore = mockRedis.evalCallCount;

      const result = await (leader as any).renewLockWithRetry();

      assert.equal(result, 0);
      // 只调用一次 eval，不重试
      assert.equal(mockRedis.evalCallCount, countBefore + 1);
    });
  });

  describe('command sequence: probe merged into renewal script', () => {
    it('should decide lock loss inside the renewal script without an extra GET round-trip', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      // 锁已归他人：续期脚本内部的 GET 比对即可判定
      mockRedis.overwrite('leader:test', 'other-instance-id', 10000);

      const getBefore = mockRedis.getCallCount;
      const result = await (leader as any).renewLockWithRetry();

      assert.equal(result, 0);
      // 判定「锁不在我手」没有产生第二次 Redis 往返
      assert.equal(mockRedis.getCallCount, getBefore);
    });

    it('should probe with GET only when the renewal call itself throws', async () => {
      leader = new Leader(mockRedis as any, { ...defaultOptions, renewRetryBaseDelay: 1 });
      const events: string[] = [];
      leader.on('revoked', () => events.push('revoked'));

      await leader.start();

      const getBefore = mockRedis.getCallCount;
      mockRedis.evalFailCount = 10; // 续期脚本持续抛错（通信类不可靠错误）

      // 只有这种不可靠错误才会触发二次探测；探测成功 -> 保留 leadership
      const probed = await waitFor(() => mockRedis.getCallCount > getBefore, 2000);
      assert.equal(probed, true);
      assert.equal(events.includes('revoked'), false);
      assert.equal(await leader.isLeader(), true);
    });
  });

  describe('leadership loss recovery', () => {
    it('should reclaim leadership quickly after renewal failure (no long vacuum)', async () => {
      // 关键回归：续期连续失败 -> 弃权重选。旧实现因旧锁未释放，
      // 会被自己的旧锁挡到 TTL 过期（本例约 1s+）；修复后应立即夺回。
      leader = new Leader(mockRedis as any, {
        ...defaultOptions,
        ttl: 2000,
        renewFactor: 0.5, // 首次续期在 t≈1000ms
        maxRenewRetries: 2,
        renewRetryBaseDelay: 10,
        wait: 100,
      });

      const events: string[] = [];
      leader.on('elected', () => events.push('elected'));
      leader.on('revoked', () => events.push('revoked'));

      await leader.start();
      assert.equal(events.filter(e => e === 'elected').length, 1);

      // 首次续期前注入故障：eval 连续失败且探测也拿不到状态 -> 判定弃权
      await new Promise(resolve => setTimeout(resolve, 900));
      mockRedis.evalFailCount = 2;
      mockRedis.failGet = true;

      assert.equal(await waitFor(() => events.includes('revoked')), true);
      const gapStart = Date.now();

      // 网络恢复（get 恢复；eval 故障也已用尽），弃权时应已原子释放旧锁
      mockRedis.failGet = false;

      assert.equal(
        await waitFor(() => events.filter(e => e === 'elected').length >= 2),
        true,
      );
      const gap = Date.now() - gapStart;

      // 修复前该间隔约等于剩余 TTL（~1s）；修复后应远小于一个 wait 周期量级
      assert.ok(gap < 500, `reclaim took ${gap}ms, expected < 500ms`);
    });

    it('should treat probe success as communication jitter and keep leadership', async () => {
      leader = new Leader(mockRedis as any, {
        ...defaultOptions,
        ttl: 2000,
        renewFactor: 0.5,
        maxRenewRetries: 2,
        renewRetryBaseDelay: 10,
      });

      const events: string[] = [];
      leader.on('revoked', () => events.push('revoked'));

      await leader.start();

      // eval 失败但 get 正常：探测会发现锁仍在自己手里 -> 不弃权
      await new Promise(resolve => setTimeout(resolve, 900));
      mockRedis.evalFailCount = 2;

      await new Promise(resolve => setTimeout(resolve, 500));

      assert.equal(events.includes('revoked'), false);
      assert.equal(await leader.isLeader(), true);
    });
  });

  describe('multi-instance', () => {
    it('should hand over leadership when lock expires: old revokes, waiter elects', async () => {
      const shared = { ttl: 400, renewFactor: 0.5, key: 'contest' };
      const a = new Leader(mockRedis as any, { ...shared, wait: 500 });
      const b = new Leader(mockRedis as any, { ...shared, wait: 10 });

      const evA: string[] = [];
      const evB: string[] = [];
      a.on('elected', () => evA.push('elected'));
      a.on('revoked', () => evA.push('revoked'));
      b.on('elected', () => evB.push('elected'));

      await a.start();
      await b.start();

      assert.deepEqual(evA, [ 'elected' ]);
      assert.deepEqual(evB, []);

      // 模拟锁自然过期
      mockRedis.delete('leader:contest');

      const ok = await waitFor(() => evB.includes('elected') && evA.includes('revoked'), 3000);
      assert.equal(ok, true);

      await a.stop();
      await b.stop();
    });
  });

  describe('handleLeadershipLoss()', () => {
    it('should emit revoked and clear internal state', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      let revokedCount = 0;
      leader.on('revoked', () => { revokedCount++; });

      await (leader as any).handleLeadershipLoss();

      assert.equal(revokedCount, 1);
      assert.equal((leader as any).isLeading, false);
    });

    it('should not emit revoked if not leading', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);

      let revokedCount = 0;
      leader.on('revoked', () => { revokedCount++; });

      await (leader as any).handleLeadershipLoss();

      assert.equal(revokedCount, 0);
    });
  });

  describe('releaseLock()', () => {
    it('should atomically release only own lock', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      await (leader as any).releaseLock();

      assert.equal(mockRedis.has('leader:test'), false);
      assert.equal(mockRedis.has('leader:test:fence'), false);
    });

    it('should not release others lock', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      // 模拟锁被其他实例获取
      mockRedis.overwrite('leader:test', 'other-instance-id', 10000);

      await (leader as any).releaseLock();

      assert.equal(mockRedis.has('leader:test'), true);
      assert.equal(mockRedis.getValue('leader:test'), 'other-instance-id');
    });

    it('should still revoke cleanly when release fails', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      // 注入释放脚本失败：stop() 不应抛错，仍要完成 revoked 流程
      const originalEval = mockRedis.eval.bind(mockRedis) as (...args: any[]) => Promise<number>;
      mockRedis.eval = async (...args: any[]) => {
        if (String(args[0]).includes('DEL')) throw new Error('Redis eval error');
        return originalEval(...args);
      };

      let received: any = null;
      leader.on('error', err => { received = err; });
      let revoked = false;
      leader.on('revoked', () => { revoked = true; });

      await leader.stop();

      assert.equal(revoked, true);
      assert.ok(received);
      assert.equal(received.name, 'LeaderError');
      assert.equal(received.code, 'release');
      assert.ok(received.cause instanceof Error);
    });
  });

  describe('clearTimers()', () => {
    it('should clear timer on stop', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      await leader.start();

      const l = leader as any;
      assert.ok(l.renewTimer !== null, 'renewTimer should be set after election');

      await leader.stop();

      assert.equal(l.renewTimer, null);
      assert.equal(l.electTimer, null);
    });
  });

  describe('exponential backoff', () => {
    it('should increase backoff delay after error', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);

      // 模拟连续失败
      (leader as any).currentBackoffDelay = 100;

      // 模拟一次错误
      const originalSet = mockRedis.set.bind(mockRedis) as (...args: any[]) => Promise<string | null>;
      let callCount = 0;
      mockRedis.set = async (...args: any[]) => {
        callCount++;
        if (callCount === 1) throw new Error('connection error');
        return originalSet(...args);
      };

      await leader.start();

      // 第一次失败后，退避延迟应该是 wait * 2 = 200
      assert.ok((leader as any).currentBackoffDelay >= 200);
    });

    it('should reset backoff on successful election', async () => {
      leader = new Leader(mockRedis as any, defaultOptions);

      // 先设置一个较大的退避值
      (leader as any).currentBackoffDelay = 5000;

      await leader.start();

      // 选举成功后应重置为 wait
      assert.equal((leader as any).currentBackoffDelay, defaultOptions.wait);
    });
  });

  describe('CustomEventEmitter', () => {
    it('should track listenerCount correctly', () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      assert.equal(leader.listenerCount(), 0);

      leader.on('elected', () => {});
      assert.equal(leader.listenerCount(), 1);

      leader.on('elected', () => {});
      assert.equal(leader.listenerCount(), 2);

      leader.on('revoked', () => {});
      assert.equal(leader.listenerCount(), 3);
      assert.equal(leader.listenerCount('elected'), 2);
      assert.equal(leader.listenerCount('revoked'), 1);
    });

    it('should list eventNames correctly', () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      leader.on('elected', () => {});
      leader.on('revoked', () => {});

      const names = leader.eventNames();
      assert.ok(names.includes('elected'));
      assert.ok(names.includes('revoked'));
      assert.equal(names.length, 2);
    });

    it('should remove all listeners', () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      leader.on('elected', () => {});
      leader.on('revoked', () => {});

      leader.removeAllListeners();
      assert.equal(leader.listenerCount(), 0);
    });

    it('should remove only specific event listeners', () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      leader.on('elected', () => {});
      leader.on('revoked', () => {});

      leader.removeAllListeners('elected');
      assert.equal(leader.listenerCount('elected'), 0);
      assert.equal(leader.listenerCount('revoked'), 1);
    });

    it('should remove all handlers for an event when off is called without a handler', () => {
      leader = new Leader(mockRedis as any, defaultOptions);
      leader.on('elected', () => {});
      leader.on('elected', () => {});

      leader.off('elected');

      assert.equal(leader.listenerCount('elected'), 0);
    });

    it('should remove once listener even if handler throws', () => {
      leader = new Leader(mockRedis as any, defaultOptions);

      // emit 会捕获 handler 异常并打日志，这里静默掉以免污染测试输出
      const originalError = console.error;
      console.error = () => {};
      try {
        leader.once('elected', () => { throw new Error('handler boom'); });
        leader.emit('elected');
      } finally {
        console.error = originalError;
      }

      assert.equal(leader.listenerCount('elected'), 0);
    });
  });
});
