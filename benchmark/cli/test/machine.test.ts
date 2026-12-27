import { detectLinuxPower, detectMachine, loadMachineId, type Machine } from '../src/machine.ts';
import { computeProfileHash } from '../src/rules.ts';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';

const base: Omit<Machine, 'profileHash' | 'machineId'> = {
	os: 'darwin',
	osRelease: '25.1.0',
	arch: 'arm64',
	libc: null,
	cpuModel: 'Apple M4 Max',
	cpuCores: 16,
	memoryBytes: 64 * 1024 ** 3,
	storage: { fsType: 'apfs', device: 'internal' },
	power: { onAC: true, lowPowerMode: false },
};

// Typed as a whole machine, so the fields the hash ignores can be varied.
const profileHash = (machine: typeof base): string => computeProfileHash(machine);

describe('computeProfileHash', () => {
	it('ignores the OS release, power state and small memory differences', () => {
		const hash = profileHash(base);
		expect(profileHash({ ...base, osRelease: '26.0.0' })).toBe(hash);
		expect(profileHash({ ...base, power: { onAC: false, lowPowerMode: true } })).toBe(hash);
		expect(profileHash({ ...base, memoryBytes: base.memoryBytes - 1024 ** 2 })).toBe(hash);
	});

	it('separates different hardware and storage', () => {
		const hash = profileHash(base);
		expect(profileHash({ ...base, cpuCores: 14 })).not.toBe(hash);
		expect(profileHash({ ...base, storage: { fsType: 'apfs', device: 'external' } })).not.toBe(
			hash
		);
		expect(profileHash({ ...base, os: 'linux', libc: 'glibc' })).not.toBe(hash);
	});
});

describe('machine id', () => {
	it('is created once and reused', () => {
		const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-machine-'));
		try {
			const id = loadMachineId(dir);
			expect(id).toMatch(/^[0-9a-f-]{36}$/);
			expect(loadMachineId(dir)).toBe(id);
			expect(detectMachine(dir, dir).machineId).toBe(id);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('refuses a malformed id instead of repairing it', () => {
		const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-machine-'));
		try {
			writeFileSync(join(dir, 'machine-id'), 'not-a-uuid\n');
			expect(() => loadMachineId(dir)).toThrow(/delete it/);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});
});

describe('Linux power supplies', () => {
	it.each([
		['discharging without a mains supply', [{ type: 'Battery', status: 'Discharging' }], false],
		[
			'discharging with USB power',
			[
				{ type: 'USB', online: '0' },
				{ type: 'Battery', status: 'Discharging' },
			],
			false,
		],
		[
			'discharging despite online mains',
			[
				{ type: 'Mains', online: '1' },
				{ type: 'Battery', status: 'Discharging' },
			],
			false,
		],
		[
			'online mains',
			[
				{ type: 'Mains', online: '0' },
				{ type: 'Mains', online: '1' },
			],
			true,
		],
		[
			'discharging peripheral battery on mains',
			[
				{ type: 'Mains', online: '1' },
				{ type: 'Battery', status: 'Discharging', scope: 'Device' },
			],
			true,
		],
		[
			'discharging system-scoped battery',
			[{ type: 'Battery', status: 'Discharging', scope: 'System' }],
			false,
		],
		['offline mains', [{ type: 'Mains', online: '0' }], false],
		['unknown battery status', [{ type: 'Battery', status: 'Unknown' }], null],
		['unreadable battery status', [{ type: 'Battery' }], null],
		['no supplies', [], null],
	] as const)('%s', (_name, supplies, onAC) => {
		const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-power-'));
		try {
			for (const [index, supply] of supplies.entries()) {
				const path = join(dir, String(index));
				mkdirSync(path);
				for (const [key, value] of Object.entries(supply)) writeFileSync(join(path, key), value);
			}
			expect(detectLinuxPower(dir)).toEqual({ onAC, lowPowerMode: null });
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});
});
