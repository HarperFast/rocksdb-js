import { RocksDatabase } from '../src/index.ts';
import { ChildCloseTimeoutError, type ChildResult, runChild } from './lib/child-process.ts';
import { generateDBPath } from './lib/util.ts';
import { type ChildProcess, spawn } from 'node:child_process';
import { once } from 'node:events';
import {
	chmodSync,
	copyFileSync,
	existsSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	rmSync,
	symlinkSync,
	utimesSync,
	writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';

const cliPath = join(import.meta.dirname, '..', 'bin', 'rocksdb-js.mjs');
const distBuilt = existsSync(join(import.meta.dirname, '..', 'dist', 'index.mjs'));
const distIndexURL = pathToFileURL(join(import.meta.dirname, '..', 'dist', 'index.mjs')).href;
const CLI_TIMEOUT_MS = 20_000;

type CLIResult = { code: number | null; stdout: string; stderr: string };

// Set when a child did not close after SIGKILL, so afterEach keeps the paths it may hold open.
let childMayBeRunning = false;

async function cli(
	args: string[],
	options: {
		bin?: string;
		cwd?: string;
		env?: NodeJS.ProcessEnv;
		input?: string;
		nodeArgs?: string[];
	} = {}
): Promise<CLIResult> {
	let result: ChildResult;
	try {
		result = await runChild(
			process.execPath,
			[...(options.nodeArgs ?? []), options.bin ?? cliPath, ...args],
			{
				deadlineMs: CLI_TIMEOUT_MS,
				cwd: options.cwd,
				env: { ...process.env, NO_COLOR: '1', ...options.env },
				input: options.input,
				// Deadline plus close wait must stay under the 30s test timeout.
				closeTimeoutMs: 5_000,
			}
		);
	} catch (error) {
		childMayBeRunning ||= error instanceof ChildCloseTimeoutError;
		throw error;
	}
	const { code, stdout, stderr, timedOut } = result;
	if (timedOut) {
		throw new Error(`CLI timed out: ${args.join(' ')}\n${stdout}\n${stderr}`);
	}
	return { code, stdout, stderr };
}

const tempPaths: string[] = [];
const liveChildren = new Set<ChildProcess>();

function tempDBPath(): string {
	const path = generateDBPath();
	tempPaths.push(path);
	return path;
}

function seed(dbPath: string, entries: Record<string, unknown>, name?: string) {
	const db = RocksDatabase.open(dbPath, name ? { name } : {});
	try {
		for (const [key, value] of Object.entries(entries)) db.putSync(key, value);
	} finally {
		db.close();
	}
}

describe.skipIf(!distBuilt || Boolean(process.versions.deno || process.versions.bun))(
	'CLI one-shot commands',
	() => {
		afterEach(async () => {
			for (const child of liveChildren) {
				if (child.exitCode === null && child.signalCode === null) {
					const closed = once(child, 'close');
					child.kill('SIGKILL');
					await closed;
				}
			}
			liveChildren.clear();
			if (!childMayBeRunning) {
				for (const path of tempPaths) rmSync(path, { force: true, recursive: true, maxRetries: 3 });
			}
			childMayBeRunning = false;
			tempPaths.length = 0;
		});

		it('requires a command for one-shot-only options, but starts the REPL without them', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'one' });

			for (const options of [['-c', 'foo'], ['--json'], ['--yes']]) {
				const result = await cli([dbPath, ...options]);
				expect(result.code).toBe(2);
				expect(result.stdout).toBe('');
				expect(result.stderr).toContain('Error: specify a command');
				expect(result.stderr).toContain('rocksdb-js [dbpath] <command>');
			}

			const repl = await cli([dbPath], { input: 'get a\nexit\n' });
			expect(repl.code).toBe(0);
			expect(repl.stdout).toContain('Type "help" for more information.');
			expect(repl.stdout).toContain('\none\n');
		});

		it('documents every command and option in --help', async () => {
			const { code, stdout } = await cli(['--help']);
			expect(code).toBe(0);
			for (const text of [
				'rocksdb-js [dbpath] <command>',
				'--json',
				'--yes',
				'--column',
				'--readonly',
				'verify-logs [name]',
				'query [start] [end]',
				'backups <dir> [subcommand] [arg]',
				'repl',
				'(REPL only)',
				'bench [args...]',
			]) {
				expect(stdout).toContain(text);
			}
			const lines = stdout.split('\n');
			const columns = [
				'Start the interactive REPL',
				'Run one command and exit',
				'Benchmark published releases',
			].map((summary) => lines.find((line) => line.endsWith(summary))?.indexOf(summary));
			expect(new Set(columns)).toEqual(new Set([columns[0]]));
			expect(columns[0]).toBeGreaterThan(0);
		});

		it('prints results to stdout and runs read commands read-only alongside a writer', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'one', b: { x: 1 }, c: 3, d: { type: 'Buffer', data: [65, 66] } });
			// Holding the database open read-write in this process takes RocksDB's LOCK, so
			// only a read-only open can succeed in the child.
			const writer = RocksDatabase.open(dbPath);
			try {
				let result = await cli([dbPath, 'get', 'a']);
				expect(result).toMatchObject({ code: 0, stdout: 'one\n', stderr: '' });

				result = await cli([dbPath, 'count', '--json']);
				expect(result.code).toBe(0);
				expect(JSON.parse(result.stdout).count).toBe(4);

				result = await cli([dbPath, 'get', 'd', '--json']);
				expect(JSON.parse(result.stdout)).toEqual({ type: 'Buffer', data: [65, 66] });

				result = await cli([dbPath, 'query', 'a', 'c', '--json']);
				expect(result.code).toBe(0);
				expect(JSON.parse(result.stdout)).toEqual([
					{ key: 'a', value: 'one' },
					{ key: 'b', value: { x: 1 } },
				]);

				result = await cli([dbPath, 'put', 'd', '4', '--yes']);
				expect(result.code).toBe(1);
				expect(result.stderr).toContain('RocksDB is already open by another process');

				result = await cli([dbPath, 'put', 'd', '4', '--yes', '--json']);
				expect(JSON.parse(result.stderr)).toEqual({
					error: 'RocksDB is already open by another process',
					code: 'ERR_DATABASE_LOCKED',
				});

				const backupDir = tempDBPath();
				result = await cli([dbPath, 'backups', backupDir, 'backup']);
				expect(result.code).toBe(1);
				expect(result.stderr).toContain('RocksDB is already open by another process');
				result = await cli([dbPath, 'backups', backupDir, 'backup', '--readonly']);
				expect(result.code).toBe(0);

				result = await cli([dbPath, 'backups', backupDir, 'restore', '--yes']);
				expect(result.code).toBe(2);
				expect(result.stderr).toContain('<backup-id>');
			} finally {
				writer.close();
			}
		});

		it('writes with put and remove, and confirms destructive commands with --yes', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'one', b: 'two' });

			expect((await cli([dbPath, 'put', 'c', 'three'])).code).toBe(0);
			expect((await cli([dbPath, 'put', 'e', ''])).code).toBe(0);
			expect((await cli([dbPath, 'put', 'q', '"quoted"'])).code).toBe(0);
			expect((await cli([dbPath, 'remove', 'a'])).code).toBe(0);

			let result = await cli([dbPath, 'clear']);
			expect(result.code).toBe(1);
			expect(result.stderr).toContain('Pass --yes to confirm');

			let db = RocksDatabase.open(dbPath, { readOnly: true });
			try {
				expect(db.getSync('a')).toBeUndefined();
				expect(db.getSync('b')).toBe('two');
				expect(db.getSync('c')).toBe('three');
				expect(db.getSync('e')).toBe('');
				expect(db.getSync('q')).toBe('"quoted"');
			} finally {
				db.close();
			}

			result = await cli([dbPath, 'clear', '--yes']);
			expect(result.code).toBe(0);
			db = RocksDatabase.open(dbPath, { readOnly: true });
			try {
				expect(db.getKeysCount()).toBe(0);
			} finally {
				db.close();
			}
		});

		it('reports failures on stderr with distinct exit codes', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'one' });

			let result = await cli([dbPath, 'get', 'missing']);
			expect(result).toMatchObject({ code: 1, stdout: '' });
			expect(result.stderr).toContain('Key not found');

			result = await cli([dbPath, 'get', 'missing', '--json']);
			expect(result.code).toBe(1);
			expect(JSON.parse(result.stderr)).toEqual({ error: 'Key not found' });

			result = await cli([dbPath, 'get']);
			expect(result.code).toBe(2);
			expect(result.stderr).toContain('Usage: get <key>');

			result = await cli([dbPath, 'frobnicate']);
			expect(result.code).toBe(2);
			expect(result.stderr).toContain('Unknown command: frobnicate');

			result = await cli([dbPath, 'repl']);
			expect(result.code).toBe(2);
			expect(result.stderr).toContain('only available in the REPL');

			result = await cli([dbPath, 'put', 'a', 'two', '--readonly']);
			expect(result.code).toBe(2);
			expect(result.stderr).toContain('not available in read-only mode');

			result = await cli(['--no-such-option', '--json']);
			expect(result.code).toBe(2);
			expect(JSON.parse(result.stderr).error).toContain('--no-such-option');
		});

		it('does not create a missing database for a read command, nor without --yes', async () => {
			const dbPath = tempDBPath();

			let result = await cli([dbPath, 'count']);
			expect(result.code).toBe(1);
			expect(result.stderr).toContain('does not exist');
			expect(existsSync(dbPath)).toBe(false);

			result = await cli([dbPath, 'put', 'a', '1']);
			expect(result.code).toBe(1);
			expect(existsSync(dbPath)).toBe(false);

			result = await cli([dbPath, 'clear', '--yes']);
			expect(result.code).toBe(1);
			expect(existsSync(dbPath)).toBe(false);

			result = await cli([dbPath, 'put', 'a', '1', '--yes']);
			expect(result.code).toBe(0);
			expect((await cli([dbPath, 'get', 'a'])).stdout).toBe('1\n');

			const emptyPath = tempDBPath();
			result = await cli([emptyPath, 'put', '--yes']);
			expect(result.code).toBe(2);
			expect(result.stderr).toContain('Usage: put <key> <value>');
			expect(existsSync(emptyPath)).toBe(false);

			result = await cli([dbPath, '-c', 'typo', 'clear', '--yes']);
			expect(result.code).toBe(1);
			expect(result.stderr).toContain('Column family "typo" does not exist');
			expect(JSON.parse((await cli([dbPath, 'columns', '--json'])).stdout)).toEqual(['default']);
		});

		it('fails a query whose rows cannot all be read, but still prints the readable ones', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'one', c: 'three' });
			const raw = RocksDatabase.open(dbPath, { encoding: 'binary' });
			try {
				// A str8 header promising 5 bytes that are not there.
				raw.putSync('b', Buffer.from([0xd9, 0x05]));
			} finally {
				raw.close();
			}

			let result = await cli([dbPath, 'query']);
			expect(result.code).toBe(1);
			expect(result.stdout).toContain("a = 'one'");
			expect(result.stdout).toContain("c = 'three'");
			expect(result.stderr).toContain('b = ');

			result = await cli([dbPath, 'query', '--json']);
			expect(result.code).toBe(1);
			const rows = JSON.parse(result.stdout);
			expect(rows.map((row: { key: string }) => row.key)).toEqual(['a', 'b', 'c']);
			expect(rows[1].error).toBeTypeOf('string');
			expect(JSON.parse(result.stderr).error).toBe('1 row(s) could not be read');
		});

		it('reports unreadable first, adjacent and last rows of a query in place', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { b: 'two', e: 'five' });
			const raw = RocksDatabase.open(dbPath, { encoding: 'binary' });
			try {
				for (const key of ['a', 'c', 'd', 'f']) raw.putSync(key, Buffer.from([0xd9, 0x05]));
			} finally {
				raw.close();
			}

			let result = await cli([dbPath, 'query', '--json']);
			expect(result.code).toBe(1);
			const rows = JSON.parse(result.stdout);
			expect(rows.map((row: { key: string }) => row.key)).toEqual(['a', 'b', 'c', 'd', 'e', 'f']);
			expect(rows.map((row: { error?: string }) => row.error === undefined)).toEqual([
				false,
				true,
				false,
				false,
				true,
				false,
			]);
			expect(rows[1].value).toBe('two');
			expect(rows[4].value).toBe('five');
			expect(JSON.parse(result.stderr).error).toBe('4 row(s) could not be read');

			result = await cli([dbPath, 'query', 'b', 'e', '--json']);
			expect(result.code).toBe(1);
			expect(JSON.parse(result.stdout).map((row: { key: string }) => row.key)).toEqual([
				'b',
				'c',
				'd',
			]);
		});

		it('exits 0 when stdout closes mid-query', { timeout: 2 * CLI_TIMEOUT_MS }, async () => {
			// The child's deadline is what is left of the test's, so it fires first.
			const deadline = Date.now() + 2 * CLI_TIMEOUT_MS - 1000;
			const dbPath = tempDBPath();
			const db = RocksDatabase.open(dbPath);
			try {
				for (let i = 0; i < 20_000; i++) db.putSync(`key${i}`, 'x'.repeat(100));
			} finally {
				db.close();
			}

			const child = spawn(process.execPath, [cliPath, dbPath, 'query'], {
				env: { ...process.env, NO_COLOR: '1' },
				stdio: ['ignore', 'pipe', 'pipe'],
			});
			liveChildren.add(child);
			let stderr = '';
			child.stderr.on('data', (chunk) => {
				stderr += chunk.toString();
			});
			child.stdout.once('data', () => child.stdout.destroy());
			let timedOut = false;
			const timer = setTimeout(() => {
				timedOut = true;
				child.kill('SIGKILL');
			}, deadline - Date.now());
			const code = await new Promise((resolve) => child.on('close', resolve));
			clearTimeout(timer);
			expect(timedOut, `CLI timed out after stdout closed\n${stderr}`).toBe(false);
			expect(stderr).toBe('');
			expect(code).toBe(0);
		});

		it.each(['EPIPE', 'ENOTCONN'])('exits 0 when a stdout write fails with %s', async (code) => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'one' });
			const preload = `process.stdout.write = function () { const e = new Error('write ${code}'); e.code = '${code}'; process.nextTick(() => this.emit('error', e)); return true; };`;
			const result = await cli([dbPath, 'get', 'a'], {
				nodeArgs: ['--import', `data:text/javascript,${encodeURIComponent(preload)}`],
			});
			expect(result.stderr).toBe('');
			expect(result.code).toBe(0);
		});

		it.each(['EPIPE', 'ENOTCONN'])(
			'closes explicitly in the %s handler, which reports a close failure',
			async (code) => {
				const dbPath = tempDBPath();
				seed(dbPath, { a: 'one' });
				// The error is emitted synchronously mid-command, while the database is still open, and
				// close() throws only during that emission: only the handler's own closeAllDatabases() can.
				const preload = [
					`import { RocksDatabase } from ${JSON.stringify(distIndexURL)};`,
					`let armed = false;`,
					`const close = RocksDatabase.prototype.close;`,
					`RocksDatabase.prototype.close = function () { if (armed) throw new Error('injected close failure'); close.call(this); };`,
					`process.stdout.write = function () { const e = new Error('write ${code}'); e.code = '${code}'; armed = true; try { this.emit('error', e); } finally { armed = false; } return true; };`,
				].join('\n');
				const result = await cli([dbPath, 'get', 'a'], {
					nodeArgs: ['--import', `data:text/javascript,${encodeURIComponent(preload)}`],
				});
				expect(result.stderr).toContain('injected close failure');
				expect(result.code).toBe(1);
			}
		);

		it.each(['EPIPE', 'ENOTCONN'])(
			'keeps an earlier exit code when the %s handler reports a close failure',
			async (code) => {
				const dbPath = tempDBPath();
				seed(dbPath, { a: 'one' });
				const preload = [
					`import { RocksDatabase } from ${JSON.stringify(distIndexURL)};`,
					`let armed = false;`,
					`const close = RocksDatabase.prototype.close;`,
					`RocksDatabase.prototype.close = function () { if (armed) throw new Error('injected close failure'); close.call(this); };`,
					`process.exitCode = 3;`,
					`process.stdout.write = function () { const e = new Error('write ${code}'); e.code = '${code}'; armed = true; try { this.emit('error', e); } finally { armed = false; } return true; };`,
				].join('\n');
				const result = await cli([dbPath, 'get', 'a'], {
					nodeArgs: ['--import', `data:text/javascript,${encodeURIComponent(preload)}`],
				});
				expect(result.stderr).toContain('injected close failure');
				expect(result.code).toBe(3);
			}
		);

		describe('close failure isolation', () => {
			const closeProbe = [
				`import { RocksDatabase } from ${JSON.stringify(distIndexURL)};`,
				`const close = RocksDatabase.prototype.close;`,
			];
			const withPreload = (lines: string[]) => [
				'--import',
				`data:text/javascript,${encodeURIComponent(lines.join('\n'))}`,
			];

			it('closes the remaining handles when the first close throws', async () => {
				const dbPath = tempDBPath();
				seed(dbPath, { a: 'one' }, 'foo');
				const nodeArgs = withPreload([
					...closeProbe,
					`let failed = false;`,
					`RocksDatabase.prototype.close = function () {`,
					`\tif (this.name === 'default') { failed = true; throw new Error('injected first close failure'); }`,
					`\tclose.call(this); if (failed) process.stderr.write('closed later handle ' + this.name + '\\n');`,
					`};`,
				]);
				const result = await cli([dbPath, '--column', 'foo', 'get', 'a'], { nodeArgs });
				expect(result.stderr).toContain('injected first close failure');
				expect(result.stderr).toContain('closed later handle foo');
				expect(result.code).toBe(1);
			});

			it('refuses to restore when closing the database for it fails', async () => {
				const dbPath = tempDBPath();
				const backupDir = tempDBPath();
				seed(dbPath, { a: 'one' });
				expect((await cli([dbPath, 'backups', backupDir, 'backup'])).code).toBe(0);
				seed(dbPath, { a: 'changed' });
				const nodeArgs = withPreload([
					...closeProbe,
					`RocksDatabase.prototype.close = function () { close.call(this); throw new Error('injected close failure'); };`,
				]);
				const result = await cli([dbPath, 'backups', backupDir, 'restore', '1', '--yes'], {
					nodeArgs,
				});
				expect(result.stderr).toContain('injected close failure');
				expect(result.code).toBe(1);
				expect((await cli([dbPath, 'get', 'a'])).stdout).toBe('changed\n');
			});

			it('closes the databases when the REPL close throws', async () => {
				const dbPath = tempDBPath();
				seed(dbPath, { a: 'one' });
				const nodeArgs = withPreload([
					...closeProbe,
					`import repl from 'node:repl';`,
					`process.stdin.isTTY = true;`,
					`repl.start = () => ({`,
					`\tcontext: {},`,
					`\ton(event) { if (event === 'exit') throw new Error('injected repl failure'); },`,
					`\tclose() { throw new Error('injected repl close failure'); },`,
					`});`,
					`RocksDatabase.prototype.close = function () { close.call(this); process.stderr.write('closed database\\n'); };`,
				]);
				const result = await cli([dbPath], { nodeArgs, input: 'get a\nrepl\n' });
				expect(result.stderr).toContain('injected repl failure');
				expect(result.stderr).toContain('injected repl close failure');
				expect(result.stderr).toContain('closed database');
				expect(result.code).toBe(1);
			});
		});

		describe('close failure after the command finishes', () => {
			const preload = [
				`import { RocksDatabase } from ${JSON.stringify(distIndexURL)};`,
				`const close = RocksDatabase.prototype.close;`,
				`RocksDatabase.prototype.close = function () { close.call(this); throw new Error('injected close failure'); };`,
			].join('\n');
			const nodeArgs = ['--import', `data:text/javascript,${encodeURIComponent(preload)}`];

			it('reports a one-shot close failure through reportError', async () => {
				const dbPath = tempDBPath();
				seed(dbPath, { a: 'one' });
				const result = await cli([dbPath, 'get', 'a'], { nodeArgs });
				expect(result.stdout).toBe('one\n');
				expect(result.stderr).toContain('injected close failure');
				expect(result.stderr).not.toContain('data:text');
				expect(result.stderr).not.toContain('unhandled');
				expect(result.code).toBe(1);
			});

			it('formats the close failure as JSON with --json', async () => {
				const dbPath = tempDBPath();
				seed(dbPath, { a: 'one' });
				const result = await cli([dbPath, 'get', 'a', '--json'], { nodeArgs });
				expect(JSON.parse(result.stderr.trim())).toMatchObject({
					error: expect.stringContaining('injected close failure'),
				});
				expect(result.code).toBe(1);
			});

			it('reports a close failure when the REPL ends at EOF', async () => {
				const dbPath = tempDBPath();
				seed(dbPath, { a: 'one' });
				const result = await cli([dbPath], { nodeArgs, input: 'get a\n' });
				expect(result.stdout).toContain('\none\n');
				expect(result.stderr).toContain('injected close failure');
				expect(result.stderr).not.toContain('data:text');
				expect(result.stderr).not.toContain('unhandled');
				expect(result.code).toBe(1);
			});
		});

		it('rethrows the range error when the row it failed on reads fine', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'one', b: 'two' });
			const preload = [
				`import { RocksDatabase } from ${JSON.stringify(distIndexURL)};`,
				`RocksDatabase.prototype.getRange = () => ({ [Symbol.iterator]: () => ({`,
				`\tnext() { throw new Error('injected range failure'); }, return() { return { done: true }; } }) });`,
				`const get = RocksDatabase.prototype.get;`,
				`RocksDatabase.prototype.get = function (...args) { process.stderr.write('probe get\\n'); return get.apply(this, args); };`,
			].join('\n');
			const result = await cli([dbPath, 'query', '--json'], {
				nodeArgs: ['--import', `data:text/javascript,${encodeURIComponent(preload)}`],
			});
			expect(result.code).toBe(1);
			expect(result.stderr.match(/probe get/g)).toHaveLength(1);
			expect(result.stderr).toContain('injected range failure');
			expect(result.stderr).not.toContain('could not be read');
			expect(result.stdout).not.toContain('"key"');
		});

		it('uses the current directory when the first argument is a command', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'one' });
			const result = await cli(['get', 'a'], { cwd: dbPath });
			expect(result).toMatchObject({ code: 0, stdout: 'one\n' });
		});

		it('rejects blank paths and required arguments instead of falling back to a default', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'one' });

			for (const args of [['', 'clear', '--yes'], [' ', 'clear', '--yes'], ['']]) {
				const result = await cli(args, { cwd: dbPath });
				expect(result.code).toBe(2);
				expect(result.stderr).toContain('database path must not be empty');
			}
			for (const args of [
				['purge-logs', '', '--yes'],
				['drop', ' '],
				['remove', ''],
				['get', ''],
			]) {
				const result = await cli([dbPath, ...args]);
				expect(result.code).toBe(2);
				expect(result.stderr).toContain('Usage:');
			}
			expect((await cli(['get', 'a'], { cwd: dbPath })).stdout).toBe('one\n');
		});

		it('selects a column family with --column', async () => {
			const dbPath = tempDBPath();
			seed(dbPath, { a: 'default-a' });
			seed(dbPath, { a: 'users-a' }, 'users');

			expect((await cli([dbPath, '-c', 'users', 'get', 'a'])).stdout).toBe('users-a\n');
			expect((await cli([dbPath, 'get', 'a'])).stdout).toBe('default-a\n');

			for (const args of [
				['-c', '', 'clear', '--yes'],
				['--column=', 'clear', '--yes'],
				['--column', ' ', 'clear', '--yes'],
				['-c', ''],
			]) {
				const empty = await cli([dbPath, ...args]);
				expect(empty.code).toBe(2);
				expect(empty.stderr).toContain('--column needs a column family name');
			}
			expect((await cli([dbPath, 'get', 'a'])).stdout).toBe('default-a\n');

			const result = await cli([dbPath, '--column', 'nope', 'count']);
			expect(result.code).toBe(1);
			expect(result.stderr).toContain('Column family "nope" does not exist');

			const columns = await cli([dbPath, 'columns', '--json']);
			expect(JSON.parse(columns.stdout)).toEqual(['default', 'users']);
		});

		it('exits non-zero from verify-logs when a log store is invalid', async () => {
			const dbPath = tempDBPath();
			const db = RocksDatabase.open(dbPath);
			try {
				const log = db.useLog('events');
				await db.transaction(async (txn) => {
					log.addEntry(Buffer.from('entry'), txn.id);
				});
			} finally {
				db.close();
			}

			let result = await cli([dbPath, 'verify-logs', '--json']);
			expect(result.code).toBe(0);
			expect(JSON.parse(result.stdout)).toMatchObject({ valid: true, invalidStores: 0 });

			const logFile = join(dbPath, 'transaction_logs', 'events', '1.txnlog');
			const bytes = readFileSync(logFile);
			bytes.writeUInt32BE(0xdeadbeef, 0);
			writeFileSync(logFile, bytes);

			result = await cli([dbPath, 'verify-logs', 'events']);
			expect(result.code).toBe(1);
			expect(result.stdout).toContain('INVALID');
		});

		it('creates, lists and verifies backups without opening the database for list/verify', async () => {
			const dbPath = tempDBPath();
			const backupDir = tempDBPath();
			seed(dbPath, { a: 'one' });

			let result = await cli([dbPath, 'backups', backupDir, 'backup', '--json']);
			expect(result.code).toBe(0);
			expect(JSON.parse(result.stdout)).toMatchObject({ subcommand: 'backup', backupId: 1 });

			result = await cli(['backups', backupDir, '--json'], { cwd: backupDir });
			expect(result.code).toBe(0);
			expect(JSON.parse(result.stdout).backups).toHaveLength(1);

			result = await cli(['backups', backupDir, 'verify', '1'], { cwd: backupDir });
			expect(result.code).toBe(0);
			expect(result.stdout).toContain('verified OK');

			for (const args of [
				...['', ' ', '-1', '1.5', '4294967296'].map((n) => [backupDir, 'purge', n]),
				[backupDir, 'verify', '4294967296'],
				['', 'purge', '0'],
				[' ', 'list'],
			]) {
				result = await cli(['backups', ...args], { cwd: backupDir });
				expect(result.code).toBe(2);
			}
			result = await cli(['backups', backupDir, '--json'], { cwd: backupDir });
			expect(JSON.parse(result.stdout).backups).toHaveLength(1);

			result = await cli(['backups', backupDir, 'verify', '9'], { cwd: backupDir });
			expect(result.code).toBe(1);
			expect(result.stderr).toContain('Backup 9 does not exist');
		});

		it('restores a backup, but never under a live writer', async () => {
			const dbPath = tempDBPath();
			const backupDir = tempDBPath();
			const freshPath = tempDBPath();
			seed(dbPath, { a: 'one' });
			expect((await cli([dbPath, 'backups', backupDir, 'backup'])).code).toBe(0);
			seed(dbPath, { a: 'changed' });

			let result = await cli([dbPath, 'backups', backupDir, 'restore', '1']);
			expect(result.code).toBe(1);
			expect(result.stderr).toContain('Pass --yes to confirm');

			result = await cli([dbPath, 'backups', backupDir, 'restore', '1', '--yes']);
			expect(result.code).toBe(0);
			expect((await cli([dbPath, 'get', 'a'])).stdout).toBe('one\n');

			result = await cli([freshPath, 'backups', backupDir, 'restore', '1', '--yes']);
			expect(result.code).toBe(0);
			expect((await cli([freshPath, 'get', 'a'])).stdout).toBe('one\n');

			const writer = RocksDatabase.open(dbPath);
			try {
				writer.putSync('a', 'live');
				result = await cli([dbPath, 'backups', backupDir, 'restore', '1', '--yes']);
				expect(result.code).toBe(1);
				expect(result.stderr).toContain('RocksDB is already open by another process');
				expect(writer.getSync('a')).toBe('live');
			} finally {
				writer.close();
			}

			result = await cli([dbPath, 'backups', backupDir, 'restore', '1', '--readonly', '--yes']);
			expect(result.code).toBe(2);
		});

		it('does not purge aged transaction logs when opening for a backup or restore', async () => {
			const dbPath = tempDBPath();
			const backupDir = tempDBPath();
			const db = RocksDatabase.open(dbPath, { transactionLogMaxSize: 400 });
			try {
				const log = db.useLog('events');
				for (let i = 0; i < 4; i++) {
					await db.transaction(async (txn) => {
						log.addEntry(Buffer.alloc(200, i), txn.id);
						db.putSync(`k${i}`, i, { transaction: txn });
					});
				}
			} finally {
				db.close();
			}
			const segment = join(dbPath, 'transaction_logs', 'events', '1.txnlog');
			expect(existsSync(join(dbPath, 'transaction_logs', 'events', '2.txnlog'))).toBe(true);
			const aged = new Date(Date.now() - 10 * 24 * 60 * 60 * 1000);
			utimesSync(segment, aged, aged);

			expect((await cli([dbPath, 'backups', backupDir, 'backup'])).code).toBe(0);
			expect(existsSync(segment)).toBe(true);

			const result = await cli([dbPath, 'backups', backupDir, 'restore', '1']);
			expect(result.code).toBe(1);
			expect(result.stderr).toContain('Pass --yes to confirm');
			expect(existsSync(segment)).toBe(true);

			expect((await cli([dbPath, 'put', 'x', 'y'])).code).toBe(0);
			expect(existsSync(segment)).toBe(false);
		});
	}
);

describe.skipIf(
	!distBuilt ||
		process.platform === 'win32' ||
		Boolean(process.versions.deno || process.versions.bun)
)('CLI bench', () => {
	const { version } = JSON.parse(
		readFileSync(join(import.meta.dirname, '..', 'package.json'), 'utf8')
	) as { version: string };
	const binDirs: string[] = [];

	afterEach(async () => {
		for (const child of liveChildren) {
			if (child.exitCode === null && child.signalCode === null) {
				const closed = once(child, 'close');
				child.kill('SIGKILL');
				await closed;
			}
		}
		liveChildren.clear();
		for (const dir of binDirs) rmSync(dir, { force: true, recursive: true });
		binDirs.length = 0;
	});

	/**
	 * A copy of the CLI laid out as installed from npm, without `benchmark/cli`, or as a checkout
	 * whose benchmark CLI is `checkoutCli` (unbuilt when it is empty). Returns the CLI's path.
	 */
	function layout(checkoutCli?: string): string {
		const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-layout-'));
		binDirs.push(dir);
		mkdirSync(join(dir, 'bin'));
		copyFileSync(cliPath, join(dir, 'bin', 'rocksdb-js.mjs'));
		symlinkSync(join(import.meta.dirname, '..', 'dist'), join(dir, 'dist'));
		if (checkoutCli !== undefined) {
			const benchDir = join(dir, 'benchmark', 'cli');
			mkdirSync(join(benchDir, 'dist', 'src'), { recursive: true });
			writeFileSync(
				join(benchDir, 'package.json'),
				JSON.stringify({
					name: '@harperfast/rocksdb-js-bench',
					bin: { 'rocksdb-js-bench': './dist/src/cli.mjs' },
				})
			);
			if (checkoutCli) writeFileSync(join(benchDir, 'dist', 'src', 'cli.mjs'), checkoutCli);
		}
		return join(dir, 'bin', 'rocksdb-js.mjs');
	}

	/** These shell scripts ahead of the system directories only, so no installed CLI or real npm is reached. */
	function stubPath(scripts: Record<string, string>): string {
		const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-stub-'));
		binDirs.push(dir);
		for (const [name, body] of Object.entries(scripts)) {
			writeFileSync(join(dir, name), `#!/bin/sh\n${body}\n`);
			chmodSync(join(dir, name), 0o755);
		}
		return [dir, '/usr/bin', '/bin'].join(delimiter);
	}

	it('forwards its arguments and exit code, defaulting run to this release', async () => {
		const PATH = stubPath({ 'rocksdb-js-bench': `printf '%s\\n' "$@"\nexit 3` });
		const bin = layout();

		const run = await cli(['bench', 'run', '--mode', 'full'], { bin, env: { PATH } });
		expect(run.code).toBe(3);
		expect(run.stdout.split('\n')).toEqual(['run', '--version', version, '--mode', 'full', '']);

		const range = await cli(['benchmark', 'run', '--versions=>=2.0.0', '--help'], {
			bin,
			env: { PATH },
		});
		expect(range.stdout.split('\n')).toEqual(['run', '--versions=>=2.0.0', '--help', '']);

		const status = await cli(['bench', 'status', '--all-profiles'], { bin, env: { PATH } });
		expect(status.stdout.split('\n')).toEqual(['status', '--all-profiles', '']);
	});

	it('says so when the benchmark CLI is not on npm', async () => {
		const PATH = stubPath({ npm: `echo 'npm error code E404' >&2\nexit 1` });
		const result = await cli(['bench', 'run'], { bin: layout(), env: { PATH } });
		expect(result.code).toBe(1);
		expect(result.stderr).toContain('@harperfast/rocksdb-js-bench@^0 is not published to npm yet');
		expect(result.stderr).not.toContain('npm install');
	});

	it('withholds the token from npm discovery and bootstrap but preserves it for the CLI', async () => {
		const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-token-'));
		binDirs.push(dir);
		const log = join(dir, 'npm-env.log');
		const finalCli = join(dir, 'bench');
		writeFileSync(finalCli, '#!/bin/sh\necho "cli token present: ${ROCKSDB_JS_BENCH_TOKEN+x}"\n');
		chmodSync(finalCli, 0o755);
		const PATH = stubPath({
			npm: `echo "$1 token present: \${ROCKSDB_JS_BENCH_TOKEN+x}" >> "$BENCH_TEST_LOG"
case "$1" in
  view) echo '"0.1.0"' ;;
  exec) echo "$BENCH_TEST_BIN" ;;
  *) exit 1 ;;
esac`,
		});
		// Exercise the interactive bootstrap without requiring a terminal in CI.
		const preload = join(dir, 'confirm.mjs');
		writeFileSync(
			preload,
			`
import readline from 'node:readline/promises';
import { syncBuiltinESMExports } from 'node:module';
Object.defineProperty(process.stdin, 'isTTY', { value: true });
Object.defineProperty(process.stdout, 'isTTY', { value: true });
readline.createInterface = () => ({ on() {}, question: async () => 'yes', close() {} });
syncBuiltinESMExports();
`
		);
		const result = await cli(['bench', 'whoami'], {
			bin: layout(),
			nodeArgs: ['--import', pathToFileURL(preload).href],
			env: {
				PATH,
				ROCKSDB_JS_BENCH_TOKEN: 'synthetic-test-token',
				BENCH_TEST_LOG: log,
				BENCH_TEST_BIN: finalCli,
			},
		});
		expect(result.code).toBe(0);
		expect(readFileSync(log, 'utf8')).toBe('view token present: \nexec token present: \n');
		expect(result.stdout.trim()).toBe('cli token present: x');
	});

	it('prints install instructions without prompting when stdin is not a terminal', async () => {
		const PATH = stubPath({ npm: `echo '"0.1.0"'` });
		const result = await cli(['bench', 'run', '--versions', '>=2.10.0'], {
			bin: layout(),
			env: { PATH },
		});
		expect(result.code).toBe(1);
		expect(result.stderr).toContain("npm install --global '@harperfast/rocksdb-js-bench@^0'");
		expect(result.stderr).toContain(
			"npm exec --yes '--package=@harperfast/rocksdb-js-bench@^0' -- rocksdb-js-bench run --versions '>=2.10.0'"
		);
		expect(result.stdout).not.toContain('Run it now');
	});

	it.each(['SIGINT', 'SIGTERM', 'SIGHUP'] as const)(
		'passes %s sent to it alone on to the benchmark CLI and exits with its code',
		async (signal) => {
			const name = signal.slice(3);
			const PATH = stubPath({
				'rocksdb-js-bench': `trap 'echo got ${name}; exit 7' ${name}\necho ready\nwhile :; do sleep 0.05; done`,
			});
			const child = spawn(process.execPath, [layout(), 'bench', 'run'], {
				env: { ...process.env, PATH },
				stdio: ['ignore', 'pipe', 'pipe'],
			});
			liveChildren.add(child);
			let stdout = '';
			child.stdout.on('data', (chunk) => (stdout += chunk));
			const closed = once(child, 'close');
			while (!stdout.includes('ready')) await once(child.stdout, 'data');
			child.kill(signal);
			const [code] = await closed;
			expect(code).toBe(7);
			expect(stdout).toContain(`got ${name}`);
		}
	);

	it("runs a checkout's own benchmark CLI rather than one on PATH", async () => {
		const PATH = stubPath({ 'rocksdb-js-bench': 'echo installed\nexit 9' });
		const bin = layout(
			'console.log(JSON.stringify(process.argv.slice(2)));\nprocess.exitCode = 4;\n'
		);
		const result = await cli(['bench', 'run', '--mode', 'full'], { bin, env: { PATH } });
		expect(result.code).toBe(4);
		expect(JSON.parse(result.stdout)).toEqual(['run', '--version', version, '--mode', 'full']);
	});

	it("asks for a build when the checkout's benchmark CLI is not built", async () => {
		const PATH = stubPath({ 'rocksdb-js-bench': 'echo installed\nexit 9' });
		const result = await cli(['bench', 'status'], { bin: layout(''), env: { PATH } });
		expect(result.code).toBe(1);
		expect(result.stdout).not.toContain('installed');
		expect(result.stderr).toContain("This checkout's rocksdb-js-bench is not built");
		expect(result.stderr).toContain('build:bench-cli');
	});
});
