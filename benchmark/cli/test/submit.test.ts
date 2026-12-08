import { submitResult } from '../src/api.ts';
import { submitCommand } from '../src/commands/submit.ts';
import type { Paths } from '../src/config.ts';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, expect, it, vi } from 'vitest';

vi.mock('../src/api.ts', () => ({ submitResult: vi.fn() }));

const dirs: string[] = [];

function resultFile(document: unknown): string {
	const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-submit-'));
	dirs.push(dir);
	const file = join(dir, 'result.json');
	writeFileSync(file, JSON.stringify(document));
	return file;
}

afterEach(() => {
	for (const dir of dirs) rmSync(dir, { force: true, recursive: true });
	dirs.length = 0;
	vi.restoreAllMocks();
});

describe('submitCommand', () => {
	const valid = {
		schemaVersion: 1,
		machine: { power: { onAC: true } },
		rocksdbJs: { version: '2.16.0' },
	};

	it.each([
		['an empty object', {}],
		['a manifest-like document', { schemaVersion: 1, suites: [] }],
		['a missing power record', { ...valid, machine: {} }],
		['a null power record', { ...valid, machine: { power: null } }],
		['a non-object power record', { ...valid, machine: { power: 'ac' } }],
		['a missing release version', { ...valid, rocksdbJs: {} }],
		['null', null],
	])('refuses %s without submitting', async (_name, document) => {
		const error = vi.spyOn(console, 'error').mockImplementation(() => {});
		const file = resultFile(document);
		expect(await submitCommand(file, {} as Paths, false)).toBe(1);
		expect(error).toHaveBeenCalledWith(`${file} is not a rocksdb-js-bench result document`);
		expect(submitResult).not.toHaveBeenCalled();
	});
});
