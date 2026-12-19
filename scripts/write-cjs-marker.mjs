// 根 package.json 的 "type": "module" 会让 dist/commonjs/*.js 被 Node 当作 ESM。
// CJS 产物目录下写入 {"type":"commonjs"} 标记，保证 require('redis-leader-ts') 正常。
import { writeFileSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const distCommonjs = resolve(dirname(fileURLToPath(import.meta.url)), '../dist/commonjs');
mkdirSync(distCommonjs, { recursive: true });
writeFileSync(resolve(distCommonjs, 'package.json'), JSON.stringify({ type: 'commonjs' }, null, 2) + '\n');
