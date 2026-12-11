import {
	countRunDirectories,
	measurementMismatch,
	platformRefusal,
	storageRefusal,
	powerRefusal,
	runtimeRefusal,
	selectVersions,
} from '../src/commands/run.ts';
import type { Packument } from '../src/install.ts';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';

const release = (version: string) => ({ version, dist: { integrity: 'sha512-x', tarball: '' } });
const packument: Packument = {
	name: '@harperfast/rocksdb-js',
	versions: Object.fromEntries(
		['2.9.0', '2.10.0', '2.11.0-beta.1', '2.11.0'].map((version) => [version, release(version)])
	),
};

describe('selectVersions', () => {
	it('selects one published stable version', () => {
		expect(selectVersions({ version: '2.10.0' }, packument)).toEqual(['2.10.0']);
		expect(() => selectVersions({ version: '2.12.0' }, packument)).toThrow(/not published/);
		expect(() => selectVersions({ version: '2.11.0-beta.1' }, packument)).toThrow(/stable/);
	});

	it('selects stable releases in a valid range, oldest first', () => {
		expect(selectVersions({ versions: '>=2.10.0' }, packument)).toEqual(['2.10.0', '2.11.0']);
		expect(() => selectVersions({ versions: 'not a range' }, packument)).toThrow(/semver range/);
	});
});

describe('powerRefusal', () => {
	it('refuses battery and low-power measurements only', () => {
		expect(powerRefusal({ power: { onAC: false, lowPowerMode: false } })).toMatch(/battery/);
		expect(powerRefusal({ power: { onAC: true, lowPowerMode: true } })).toMatch(/low-power/);
		expect(powerRefusal({ power: { onAC: true, lowPowerMode: false } })).toBeUndefined();
		expect(powerRefusal({ power: { onAC: null, lowPowerMode: null } })).toBeUndefined();
	});
});

describe('measurementMismatch', () => {
	it('accepts the manifest versions and names a mismatch', () => {
		const manifest = { vitest: '5.1.1', tinybench: '6.2.5' };
		expect(measurementMismatch(manifest, manifest)).toBeUndefined();
		expect(measurementMismatch({ vitest: '5.1.1', tinybench: '6.3.0' }, manifest)).toMatch(
			/Tinybench 6\.3\.0.*Tinybench 6\.2\.5; reinstall/
		);
	});
});

describe('storageRefusal', () => {
	it('refuses an in-memory data directory', () => {
		for (const fsType of ['tmpfs', 'ramfs']) {
			expect(storageRefusal({ fsType, device: 'unknown' }, '/tmp/x')).toMatch(/is in memory/);
		}
		expect(storageRefusal({ fsType: 'ext4', device: 'unknown' }, '/data')).toBeUndefined();
	});
});

describe('platformRefusal', () => {
	it('refuses Windows only', () => {
		expect(platformRefusal('win32')).toMatch(/Windows is not supported/);
		expect(platformRefusal('darwin')).toBeUndefined();
		expect(platformRefusal('linux')).toBeUndefined();
	});
});

describe('runtimeRefusal', () => {
	it('refuses a runtime that cannot be started', () => {
		const empty = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-path-'));
		try {
			expect(runtimeRefusal('bun', { PATH: empty })).toEqual({
				message: expect.stringMatching(/Cannot run bun/),
			});
		} finally {
			rmSync(empty, { recursive: true, force: true });
		}
		expect(runtimeRefusal('node', process.env)).toBeUndefined();
	});

	// A POSIX shell script and signal; Windows would not find a `bun` without an extension.
	it.skipIf(process.platform === 'win32')(
		'reports a probe stopped by Ctrl-C as an interrupt, not a missing runtime',
		() => {
			const bin = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-path-'));
			try {
				writeFileSync(join(bin, 'bun'), '#!/bin/sh\nkill -INT $$\n', { mode: 0o755 });
				expect(runtimeRefusal('bun', { PATH: bin })).toEqual({
					message: 'Interrupted',
					signal: 'SIGINT',
				});
			} finally {
				rmSync(bin, { recursive: true, force: true });
			}
		}
	);
});

describe('countRunDirectories', () => {
	it('counts only directories named the way a run names them', () => {
		const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-count-'));
		try {
			mkdirSync(join(dir, 'rocksdb-js-bench-0123456789ab'));
			mkdirSync(join(dir, 'rocksdb-js-bench-notarun'));
			mkdirSync(join(dir, 'run-2026'));
			writeFileSync(join(dir, 'rocksdb-js-bench-abcdefabcdef'), '');
			expect(countRunDirectories(dir, /^rocksdb-js-bench-[0-9a-f]{12}$/)).toBe(1);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});
});
