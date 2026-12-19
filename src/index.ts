// index.ts - 包主入口
// 框架无关的 Redis Leader 选举库：零运行时依赖，
// 任何 Node.js 项目（Express / Fastify / Koa / NestJS / Hono / 裸进程）都可按需接入。
export { Leader } from './lib/leader.js';
export type { LeaderOptions, LeaderEvents, RedisLike, LeaderErrorCode } from './lib/leader.js';
export { LeaderError } from './lib/leader.js';

// Leader 继承自它，导出以便需要扩展或做类型标注的使用方引用
export { CustomEventEmitter } from './lib/event-emitter.js';
export type { EventMap, EventHandler } from './lib/event-emitter.js';
