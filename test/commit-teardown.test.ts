import { runChild } from './lib/child-process.ts';
import { generateDBPath } from './lib/util.ts';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';

const fixturePath = join(__dirname, 'fixtures', 'fork-commit-teardown.mts');

// Default (single-lane) and two-lane pipeline both have their own
// completion-vs-teardown window; legacy (`0`) doesn't use the commit thread
// at all, so it's out of scope for this repro.
const COMMIT_THREAD_MODES: Array<{ label: string; mode: string | undefined }> = [
	{ label: 'default', mode: undefined },
	{ label: '2', mode: '2' },
];

const retry = process.versions.deno && process.platform === 'darwin' ? 1 : 0;

const TEST_TIMEOUT_MS = 120_000;
// Below the test timeout, so a hung child is killed and reaped and the failure
// carries its stderr rather than a bare Vitest timeout.
const CHILD_BUDGET_MS = 90_000;

/**
 * Runs the repro fixture in a child process so a native abort (SIGABRT/SIGSEGV)
 * from an async-commit completion racing worker-env teardown surfaces as a
 * signal / non-zero exit instead of taking down vitest. Loops a few iterations
 * to give CI a useful detection rate while keeping wall time bounded.
 */
// One iteration where worker spawns are slow (Bun; macOS/Windows CI), two on
// Linux Node — see the fixture's ROUNDS note.
async function expectSurvives(
	commitThreadMode: string | undefined,
	iterations = process.versions.bun || process.platform === 'darwin' || process.platform === 'win32'
		? 1
		: 2
): Promise<void> {
	// Widen the commit-thread completion window via the test seam so the
	// completion-vs-teardown race reproduces deterministically; natural
	// timing only surfaces it at production scale.
	const env: NodeJS.ProcessEnv = { ...process.env, ROCKSDB_JS_COMMIT_DELAY_MS: '25' };
	if (commitThreadMode === undefined) {
		delete env.ROCKSDB_JS_COMMIT_THREAD;
	} else {
		env.ROCKSDB_JS_COMMIT_THREAD = commitThreadMode;
	}
	const budgetEnd = performance.now() + CHILD_BUDGET_MS;

	for (let i = 0; i < iterations; i++) {
		const deadlineMs = Math.max(0, Math.floor(budgetEnd - performance.now()));
		const { code, signal, stderr, timedOut } = await runChild(
			process.execPath,
			[fixturePath, generateDBPath()],
			{ deadlineMs, env }
		);
		const context = `ROCKSDB_JS_COMMIT_THREAD=${commitThreadMode ?? 'default'} iteration=${i}\nRepro child stderr:\n${stderr}`;
		expect(timedOut, `repro child did not exit within ${deadlineMs}ms; ${context}`).toBe(false);
		expect(signal, context).toBeNull();
		expect(code, context).toBe(0);
	}
}

describe('Async commit completion vs. worker env teardown', () => {
	it.each(COMMIT_THREAD_MODES)(
		'should survive worker env teardown with commits in flight on the shared commit thread (ROCKSDB_JS_COMMIT_THREAD=$label)',
		{
			// The single retry is limited to the pre-existing Deno/macOS crash in #746.
			retry,
			// Worker spawn/teardown dominates wall time and is slow on macOS/Windows.
			timeout: TEST_TIMEOUT_MS,
		},
		({ mode }) => expectSurvives(mode)
	);
});

describe('Async commit completion vs. foreign shutdown()/destroy()', () => {
	const ALL_MODES = [...COMMIT_THREAD_MODES, { label: '0', mode: '0' }];
	const inlineEnvGone = {
		ROCKSDB_JS_COMMIT_THREAD_START_FAILURE: '1',
		ROCKSDB_JS_COMMIT_DISPATCH_FAILURE: '1',
	};
	it.skipIf(!!process.versions.deno).each([
		...ALL_MODES.flatMap((mode) =>
			['shutdown', 'destroy'].map((closer) => ({
				...mode,
				owner: 'completion',
				fixture: 'fork-commit-async-shutdown.mts',
				args: [closer],
				name: closer,
				seams: {},
			}))
		),
		...COMMIT_THREAD_MODES.flatMap((mode) =>
			['shutdown', 'destroy'].map((closer) => ({
				...mode,
				owner: 'inline env-gone fallback',
				fixture: 'fork-commit-async-shutdown.mts',
				args: [closer],
				name: closer,
				seams: inlineEnvGone,
			}))
		),
		...ALL_MODES.flatMap((mode) =>
			['shutdown', 'destroy'].flatMap((closer) => [
				{
					...mode,
					owner: 'teardown completion',
					fixture: 'fork-commit-reaper-shutdown.mts',
					args: ['committed', closer],
					name: `committed, ${closer}`,
					seams: {},
				},
				{
					...mode,
					owner: 'reaper',
					fixture: 'fork-commit-reaper-shutdown.mts',
					args: ['pending', closer],
					name: `pending, ${closer}`,
					seams: {},
				},
			])
		),
	])(
		'waits for the $owner close ($name, ROCKSDB_JS_COMMIT_THREAD=$label)',
		{ timeout: 30_000 },
		async ({ mode, fixture, args, seams }) => {
			const env: NodeJS.ProcessEnv = {
				...process.env,
				...seams,
				ROCKSDB_JS_TXN_CLOSE_DRAIN_LATCH: '1',
			};
			if (mode === undefined) {
				delete env.ROCKSDB_JS_COMMIT_THREAD;
			} else {
				env.ROCKSDB_JS_COMMIT_THREAD = mode;
			}
			const { code, signal, stderr, timedOut } = await runChild(
				process.execPath,
				[join(__dirname, 'fixtures', fixture), generateDBPath(), ...args],
				{ deadlineMs: 20_000, env }
			);
			expect({ code, signal, stderr, timedOut }).toEqual({
				code: 0,
				signal: null,
				stderr: '',
				timedOut: false,
			});
		}
	);
});

// Both callbacks share completeCommitWork; exercise legacy completion as well as TSFN delivery.
describe('Coordinated retry setup exceptions', () => {
	const modes = [{ mode: '0' }, { mode: '1' }, { mode: '2' }];
	it
		.skipIf(!!process.versions.deno)
		.each(modes.flatMap((mode) => [7, 8].map((stage) => ({ ...mode, stage }))))(
		'rejects and drains the next result (stage=$stage, mode=$mode)',
		{ timeout: 30_000 },
		async ({ mode, stage }) => {
			const { code, signal, stdout, stderr, timedOut } = await runChild(
				process.execPath,
				[
					join(__dirname, 'fixtures', 'fork-commit-retry-exception.mts'),
					generateDBPath(),
					String(stage),
				],
				{
					deadlineMs: 20_000,
					env: { ...process.env, ROCKSDB_JS_COMMIT_THREAD: mode },
				}
			);
			expect({ code, signal, stderr, timedOut }).toEqual({
				code: 0,
				signal: null,
				stderr: '',
				timedOut: false,
			});
			expect(stdout).toContain('"ok":true');
		}
	);
});

// A retryable commit failure replaces the RocksDB transaction; failing to allocate the replacement
// must leave the handle on its old transaction and settle the commit, in every commit mode.
describe('Commit retry reset exceptions', () => {
	// `inline`: no commit thread starts, so the commit and its reset run on the JS thread.
	const modes = ['0', '1', '2', 'inline'];
	it
		.skipIf(!!process.versions.deno)
		.each(modes.flatMap((mode) => ['async', 'sync'].map((kind) => ({ mode, kind }))))(
		'rejects and keeps the transaction usable (kind=$kind, mode=$mode)',
		{ timeout: 30_000 },
		async ({ mode, kind }) => {
			const { code, signal, stdout, stderr, timedOut } = await runChild(
				process.execPath,
				[join(__dirname, 'fixtures', 'fork-commit-reset-exception.mts'), generateDBPath(), kind],
				{
					deadlineMs: 20_000,
					env: {
						...process.env,
						ROCKSDB_JS_COMMIT_THREAD: mode === 'inline' ? '1' : mode,
						...(mode === 'inline' ? { ROCKSDB_JS_COMMIT_THREAD_START_FAILURE: '1' } : {}),
					},
				}
			);
			expect({ code, signal, stderr, timedOut }).toEqual({
				code: 0,
				signal: null,
				stderr: '',
				timedOut: false,
			});
			expect(stdout).toContain('"ok":true');
		}
	);
});
