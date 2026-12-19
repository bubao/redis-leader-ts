// lib/leader.ts
import assert from 'node:assert';
import { randomUUID } from 'node:crypto';
import { CustomEventEmitter } from './event-emitter.js';

/**
 * Redis 客户端最小接口：本库只用到这三个方法。
 * ioredis 天然满足；任何兼容实现（含 mock）都可注入。
 */
export interface RedisLike {
  get(key: string): Promise<string | null>;
  set(key: string, value: string, ...args: any[]): Promise<unknown>;
  eval(script: string, numKeys: number, ...args: any[]): Promise<unknown>;
}

/**
 * Leader 选举选项
 */
export interface LeaderOptions {
  /** Leader 锁的过期时间（毫秒） */
  ttl?: number;
  /** 重试选举的间隔时间（毫秒） */
  wait?: number;
  /** 选举锁的键名前缀，最终键为 leader:<key> */
  key?: string;
  /** 续期因子（0-1之间），续期间隔 = max(100, ttl × renewFactor) */
  renewFactor?: number;
  /** 续期连续失败后放弃 Leadership 的重试次数 */
  maxRenewRetries?: number;
  /** 续期重试的基础退避（毫秒），第 n 次重试等待 base × 2^(n-1)，上限 2000ms */
  renewRetryBaseDelay?: number;
}

/**
 * Leader 错误码：标识错误发生的阶段，便于使用方程序化区分
 */
export type LeaderErrorCode = 'elect' | 'renew' | 'release' | 'status';

/**
 * Leader 统一错误类型
 */
export class LeaderError extends Error {
  public constructor(
    public readonly code: LeaderErrorCode,
    message: string,
    options?: { cause?: unknown },
  ) {
    super(message, options as ErrorOptions);
    this.name = 'LeaderError';
  }
}

/**
 * Leader 事件
 */
export type LeaderEvents = {
  elected: () => void;
  revoked: () => void;
  error: (error: LeaderError) => void;
};

/**
 * Redis Leader 选举实现
 */
export class Leader extends CustomEventEmitter<LeaderEvents> {
  /** 默认选项 */
  static readonly DEFAULT_OPTIONS: Required<LeaderOptions> = {
    ttl: 10000,
    wait: 1000,
    key: 'default',
    renewFactor: 0.5,
    maxRenewRetries: 3,
    renewRetryBaseDelay: 100,
  };

  private readonly id: string;
  private readonly redis: RedisLike;
  private readonly options: Required<LeaderOptions>;
  private readonly key: string;
  /** fencing token 存储键：leader:<key>:fence */
  private readonly fenceKey: string;

  private renewTimer: NodeJS.Timeout | null = null;
  private electTimer: NodeJS.Timeout | null = null;
  private isRunning = false;
  private isLeading = false;

  /** 当前退避延迟（毫秒），用于指数退避 */
  private currentBackoffDelay: number;

  /**
   * 弃权重选后，旧锁可能仍残留在 Redis 里（此前误判弃权）。
   * 置位后下一次抢锁失败会先探测并清理自己的旧锁，避免被它挡住直到 TTL 过期。
   */
  private mayHoldStaleLock = false;

  constructor(redis: RedisLike, options?: LeaderOptions) {
    super();

    assert(redis, '[redis-leader-ts] Redis 客户端不能为空');

    this.id = randomUUID();
    this.redis = redis;
    this.options = { ...Leader.DEFAULT_OPTIONS, ...options };

    // 验证选项
    assert(this.options.ttl > 0, '[redis-leader-ts] ttl 必须大于 0');
    assert(this.options.wait > 0, '[redis-leader-ts] wait 必须大于 0');
    assert(
      typeof this.options.key === 'string' && this.options.key.length > 0,
      '[redis-leader-ts] key 必须是非空字符串',
    );
    assert(
      this.options.renewFactor > 0 && this.options.renewFactor < 1,
      '[redis-leader-ts] renewFactor 必须在 0 和 1 之间',
    );
    assert(
      this.options.maxRenewRetries > 0,
      '[redis-leader-ts] maxRenewRetries 必须大于 0',
    );
    assert(
      this.options.renewRetryBaseDelay > 0,
      '[redis-leader-ts] renewRetryBaseDelay 必须大于 0',
    );

    this.key = `leader:${this.options.key}`;
    this.fenceKey = `${this.key}:fence`;
    this.currentBackoffDelay = this.options.wait;
  }

  /**
   * 启动 Leader 选举
   */
  public async start(): Promise<void> {
    if (this.isRunning) return;

    this.isRunning = true;
    this.currentBackoffDelay = this.options.wait;
    await this.attemptElect();
  }

  /**
   * 停止 Leader 选举
   */
  public async stop(): Promise<void> {
    if (!this.isRunning) return;

    this.isRunning = false;

    try {
      if (this.isLeading) {
        await this.releaseLock();
        this.isLeading = false;
        this.emit('revoked');
      }
    } finally {
      this.clearTimers();
    }
  }

  /**
   * 检查当前实例是否为 Leader
   */
  public async isLeader(): Promise<boolean> {
    try {
      const currentId = await this.redis.get(this.key);
      return currentId === this.id;
    } catch (err) {
      this.emit('error', new LeaderError('status', `检查 Leader 状态失败: ${(err as Error).message}`, { cause: err }));
      return false;
    }
  }

  /**
   * 读取当前持有的 fencing token（单调递增，每次续期 +1）。
   * 返回 null 表示当前不是 Leader、token 不存在或 Redis 出错（出错会触发 error 事件）。
   *
   * 业务侧把 token 一并写入任务表/存储，存储侧只接受更大 token 的写入，
   * 即可避免「旧 Leader 未察觉丢锁仍写数据」造成的双主写入。
   */
  public async getFenceToken(): Promise<number | null> {
    try {
      const raw = await this.redis.get(this.fenceKey);
      if (raw === null) return null;
      const token = Number(raw);
      return Number.isFinite(token) ? token : null;
    } catch (err) {
      this.emit('error', new LeaderError('status', `读取 fencing token 失败: ${(err as Error).message}`, { cause: err }));
      return null;
    }
  }

  /**
   * 尝试获取 Leader 身份
   */
  private async attemptElect(): Promise<void> {
    if (!this.isRunning) return;

    try {
      const acquired = await this.redis.set(this.key, this.id, 'PX', this.options.ttl, 'NX');

      if (acquired === 'OK') {
        // 获取锁成功，成为 Leader
        this.currentBackoffDelay = this.options.wait;
        this.isLeading = true;
        this.mayHoldStaleLock = false;

        // 初始化 fencing token；失败可在首次续期时自愈（INCR 不存在的键得到 1）
        try {
          await this.redis.set(this.fenceKey, '0', 'PX', this.options.ttl, 'NX');
        } catch {
          // 忽略：续期脚本会用 INCR 自愈
        }

        this.emit('elected');

        // 启动续期定时器
        this.scheduleRenewal();
      } else {
        // 未获取到锁：若此前弃权时旧锁仍归自己，先原子清理再等待重试，
        // 否则会被自己的旧锁挡到 TTL 过期，造成集群无 Leader 真空期。
        if (this.mayHoldStaleLock) {
          this.mayHoldStaleLock = false;
          let currentId: string | null = null;
          try {
            currentId = await this.redis.get(this.key);
          } catch {
            // 探测失败不阻塞重试节奏
          }
          if (currentId === this.id) {
            await this.releaseLock();
          }
        }

        // 安排下次尝试（带随机抖动，避免惊群效应）
        const jitter = this.currentBackoffDelay * 0.5;
        this.electTimer = setTimeout(
          () => this.attemptElect(),
          this.currentBackoffDelay + Math.random() * jitter,
        );
      }
    } catch (err) {
      this.emit('error', new LeaderError('elect', `尝试获取 Leader 身份失败: ${(err as Error).message}`, { cause: err }));

      // 指数退避，最大不超过 30 秒（同样带抖动，避免多实例同步重试）
      this.currentBackoffDelay = Math.min(this.currentBackoffDelay * 2, 30_000);
      const jitter = this.currentBackoffDelay * 0.5;
      this.electTimer = setTimeout(
        () => this.attemptElect(),
        this.currentBackoffDelay + Math.random() * jitter,
      );
    }
  }

  /**
   * 安排续期（使用递归 setTimeout 避免异步操作重叠）
   */
  private scheduleRenewal(): void {
    const interval = Math.max(100, this.options.ttl * this.options.renewFactor);

    this.renewTimer = setTimeout(async () => {
      try {
        const token = await this.renewLockWithRetry();
        if (token > 0) {
          // 续期成功，安排下次续期
          if (this.isRunning && this.isLeading) {
            this.scheduleRenewal();
          }
        } else {
          // 锁已被其他实例获取，失去 Leadership
          await this.handleLeadershipLoss();
        }
      } catch (err) {
        this.emit('error', new LeaderError('renew', `续期 Leader 锁失败: ${(err as Error).message}`, { cause: err }));

        // 通信抖动下锁可能仍在自己手里：再探测一次，避免误判弃权导致集群无 Leader
        const stillMine = await this.probeStillMine();
        if (stillMine && this.isRunning && this.isLeading) {
          this.scheduleRenewal();
        } else {
          await this.handleLeadershipLoss();
        }
      }
    }, interval);
  }

  /**
   * 带重试的续期：成功返回新的 fencing token，锁已丢失返回 0，重试用尽抛错
   */
  private async renewLockWithRetry(): Promise<number> {
    let lastErr: unknown;

    for (let attempt = 1; attempt <= this.options.maxRenewRetries; attempt++) {
      try {
        // 一条 Lua 原子完成：比对持有者 -> 续期锁 -> INCR fencing token -> 给 token 同寿命
        const script = `
          if redis.call("GET", KEYS[1]) == ARGV[1] then
            redis.call("PEXPIRE", KEYS[1], ARGV[2])
            local token = redis.call("INCR", KEYS[2])
            redis.call("PEXPIRE", KEYS[2], ARGV[2])
            return token
          else
            return 0
          end
        `;

        const result = await this.redis.eval(script, 2, this.key, this.fenceKey, this.id, this.options.ttl);
        const token = Number(result);

        if (!Number.isFinite(token) || token <= 0) {
          // 锁已过期或被其他实例获取，不重试
          return 0;
        }

        return token;
      } catch (err) {
        lastErr = err;
        if (attempt < this.options.maxRenewRetries) {
          // 指数退避，单次重试等待上限 2000ms
          const retryDelay = Math.min(
            this.options.renewRetryBaseDelay * Math.pow(2, attempt - 1),
            2000,
          );
          await new Promise(resolve => setTimeout(resolve, retryDelay));
        }
      }
    }

    throw lastErr;
  }

  /**
   * 探测锁是否仍在自己手里（用于续期失败后的二次确认）
   */
  private async probeStillMine(): Promise<boolean> {
    try {
      return (await this.redis.get(this.key)) === this.id;
    } catch {
      // 探测本身失败：保守视为已丢失，进入弃权流程
      return false;
    }
  }

  /**
   * 处理 Leader 身份丢失
   */
  private async handleLeadershipLoss(): Promise<void> {
    if (!this.isLeading) return;

    this.clearTimers();
    this.isLeading = false;

    // 锁若仍归自己，先原子释放再重新选举，避免被自己的旧锁挡住直到 TTL 过期
    await this.releaseLock();
    this.mayHoldStaleLock = true;

    this.emit('revoked');

    if (this.isRunning) {
      // 重置退避延迟后重新参与选举
      this.currentBackoffDelay = this.options.wait;
      this.electTimer = setTimeout(
        () => this.attemptElect(),
        this.currentBackoffDelay,
      );
    }
  }

  /**
   * 释放 Leader 锁（同时删除 fencing token）。
   * 返回 true 表示已确认锁不再归自己（释放成功或本来就不是自己的）；false 表示释放失败（网络等）。
   */
  private async releaseLock(): Promise<boolean> {
    try {
      // 使用 Lua 脚本原子性地释放锁与 token，只会操作自己持有的锁
      const script = `
        if redis.call("GET", KEYS[1]) == ARGV[1] then
          return redis.call("DEL", KEYS[1], KEYS[2])
        else
          return 0
        end
      `;

      await this.redis.eval(script, 2, this.key, this.fenceKey, this.id);
      return true;
    } catch (err) {
      this.emit('error', new LeaderError('release', `释放 Leader 锁失败: ${(err as Error).message}`, { cause: err }));
      return false;
    }
  }

  /**
   * 清除所有定时器
   */
  private clearTimers(): void {
    if (this.renewTimer) {
      clearTimeout(this.renewTimer);
      this.renewTimer = null;
    }

    if (this.electTimer) {
      clearTimeout(this.electTimer);
      this.electTimer = null;
    }
  }
}
