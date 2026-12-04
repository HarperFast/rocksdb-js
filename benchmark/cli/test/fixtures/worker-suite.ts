import { defineBenchmark, describe, type Store } from '../../src/harness/index.ts';
import { mkdirSync } from 'node:fs';

const store: Store = {
	name: 'fake',
	open: (path) => {
		mkdirSync(path, { recursive: true });
		return {};
	},
	close: () => {},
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
});
