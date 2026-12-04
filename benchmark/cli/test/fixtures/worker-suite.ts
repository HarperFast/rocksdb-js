import { defineBenchmark, describe, type Store } from '../../src/harness/index.ts';
import { randomUUID } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const store: Store = {
	name: 'fake',
	open: (path) => {
		mkdirSync(path, { recursive: true });
		return { path };
	},
	// Leaves a marker per closed handle, so a test can tell which workers closed.
	close: (db) => writeFileSync(join(db.path, `closed-${randomUUID()}`), ''),
};

describe('worker fixture', () => {
	defineBenchmark({ name: 'ok', bench() {} }, store, 'worker');
	defineBenchmark(
		{
			name: 'setup throws',
			setup() {
				throw new Error('setup boom');
			},
			bench() {},
		},
		store,
		'worker'
	);
	defineBenchmark(
		{
			name: 'bench throws',
			bench() {
				throw new Error('bench boom');
			},
		},
		store,
		'worker'
	);
	defineBenchmark(
		{
			name: 'bench exits',
			bench() {
				process.exit(3);
			},
		},
		store,
		'worker'
	);
	defineBenchmark(
		{
			name: 'teardown throws',
			bench() {},
			teardown() {
				throw new Error('teardown boom');
			},
		},
		store,
		'worker'
	);
	defineBenchmark(
		{
			name: 'exits nonzero after teardown',
			bench() {},
			teardown() {
				process.exitCode = 3;
			},
		},
		store,
		'worker'
	);
	defineBenchmark(
		{
			name: 'bench never settles',
			bench() {
				return new Promise(() => {});
			},
		},
		store,
		'worker'
	);
	defineBenchmark(
		{
			name: 'one bench throws',
			setup(ctx) {
				// The first worker to claim this directory becomes the one that fails.
				try {
					mkdirSync(join(ctx.db.path, 'thrower'));
					ctx.thrower = true;
				} catch {
					ctx.thrower = false;
				}
			},
			async bench(ctx) {
				await new Promise((resolve) => setTimeout(resolve, 20));
				if (ctx.thrower) {
					throw new Error('one worker failed');
				}
			},
		},
		store,
		'worker'
	);
	defineBenchmark(
		{
			name: 'bench rejects with undefined',
			bench() {
				return Promise.reject(undefined);
			},
		},
		store,
		'worker'
	);
	defineBenchmark(
		{
			name: 'bench never settles (aborted)',
			bench() {
				return new Promise(() => {});
			},
		},
		store,
		'worker'
	);
});
