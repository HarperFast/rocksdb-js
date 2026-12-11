import { filesHash, moduleClosure, workloadHash } from '../src/workload.ts';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

describe('workload hash', () => {
	let dir: string;

	beforeEach(() => {
		dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-workload-'));
		mkdirSync(join(dir, 'harness'));
		writeFileSync(join(dir, 'suite.mjs'), `import { run } from './harness/index.mjs';\nrun();\n`);
		writeFileSync(
			join(dir, 'harness', 'index.mjs'),
			`export { data } from './data.mjs';\nexport function run() {}\nconst lazy = () => import('./lazy.mjs');\n`
		);
		writeFileSync(join(dir, 'harness', 'data.mjs'), 'export const data = 1;\n');
		writeFileSync(join(dir, 'harness', 'lazy.mjs'), 'export {};\n');
		writeFileSync(join(dir, 'unrelated.mjs'), 'export const other = 1;\n');
	});

	afterEach(() => {
		if (dir) {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	const hash = () =>
		workloadHash({
			id: 'suite > bench',
			mode: 'full',
			filesHash: filesHash(dir, moduleClosure([join(dir, 'suite.mjs')])),
			vitest: '5.1.1',
			tinybench: '6.2.5',
		});

	it('follows static, re-export and dynamic relative imports', () => {
		expect(moduleClosure([join(dir, 'suite.mjs')])).toEqual(
			['harness/data.mjs', 'harness/index.mjs', 'harness/lazy.mjs', 'suite.mjs'].map((file) =>
				join(dir, file)
			)
		);
	});

	it('changes when a module the suite reaches changes', () => {
		const before = hash();
		writeFileSync(join(dir, 'harness', 'data.mjs'), 'export const data = 2;\n');
		expect(hash()).not.toBe(before);
	});

	it('is unchanged by modules the suite does not reach', () => {
		const before = hash();
		writeFileSync(join(dir, 'unrelated.mjs'), 'export const other = 2;\n');
		expect(hash()).toBe(before);
	});

	it('changes with the measurement library versions', () => {
		const identity = {
			id: 'x',
			mode: 'full',
			filesHash: 'f',
			vitest: '5.1.1',
			tinybench: '6.2.5',
		};
		expect(workloadHash({ ...identity, tinybench: '6.2.6' })).not.toBe(workloadHash(identity));
	});
});
