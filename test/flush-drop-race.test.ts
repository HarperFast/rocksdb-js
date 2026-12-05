import { runChild } from './lib/child-process.ts';
import { generateDBPath } from './lib/util.ts';
import { rmSync } from 'node:fs';
import { join } from 'node:path';
import { describe, it } from 'vitest';

// The latch seam is read once at module load, so each case runs in a child process.
const fixture = join(__dirname, 'fixtures', 'fork-flush-drop-race.mts');
const nodeExecutable =
	process.env.NODE_BINARY ??
	(process.versions.bun || process.versions.deno
		? (process.env.npm_node_execpath ?? 'node')
		: process.execPath);

async function runFixture(mode: string, extraEnv: Record<string, string> = {}): Promise<void> {
	const dbPath = generateDBPath();
	const { code, signal, stdout, stderr, timedOut } = await runChild(
		nodeExecutable,
		[fixture, dbPath, mode],
		{
			deadlineMs: 20_000,
			env: { ...process.env, ROCKSDB_JS_FLUSH_DROP_LATCH_MS: '5000', ...extraEnv },
			closeTimeoutMs: 3_000,
		}
	);
	if (timedOut) throw new Error(`${mode} fixture timed out\n${stdout}${stderr}`);
	if (code !== 0 || signal !== null) {
		throw new Error(`${mode} fixture failed (code=${code}, signal=${signal})\n${stdout}${stderr}`);
	}
	if (!process.env.KEEP_FILES) rmSync(dbPath, { force: true, recursive: true });
}

describe('Flush racing a column-family drop', () => {
	for (const mode of ['attempted', 'failed-attempt']) {
		it(
			`flushes a still-live family whose physical drop has started (${mode})`,
			() => runFixture(mode, { ROCKSDB_JS_DROP_BEFORE_NATIVE_DELAY_MS: '5000' }),
			25_000
		);
	}

	it(
		'flushes the live families when a snapshotted family is dropped (async flush)',
		() => runFixture('async'),
		25_000
	);

	it(
		'flushes live families when a drop reports failure after physical removal',
		() => runFixture('post-drop-failure'),
		25_000
	);

	it(
		'flushes the live families when another env drops a snapshotted family (flushSync)',
		() => runFixture('sync'),
		25_000
	);

	it(
		'still flushes a family dropped mid-flush whose removal waits on an admitted commit',
		() => runFixture('deferred', { ROCKSDB_JS_COMMIT_EXECUTE_DELAY_MS: '5000' }),
		25_000
	);
});
