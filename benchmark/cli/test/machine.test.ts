import { computeProfileHash, detectMachine, loadMachineId, type Machine } from '../src/machine.ts';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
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

describe('computeProfileHash', () => {
	it('ignores the OS release, power state and small memory differences', () => {
		const hash = computeProfileHash(base);
		expect(computeProfileHash({ ...base, osRelease: '26.0.0' })).toBe(hash);
		expect(computeProfileHash({ ...base, power: { onAC: false, lowPowerMode: true } })).toBe(hash);
		expect(computeProfileHash({ ...base, memoryBytes: base.memoryBytes - 1024 ** 2 })).toBe(hash);
	});

	it('separates different hardware and storage', () => {
		const hash = computeProfileHash(base);
		expect(computeProfileHash({ ...base, cpuCores: 14 })).not.toBe(hash);
		expect(
			computeProfileHash({ ...base, storage: { fsType: 'apfs', device: 'external' } })
		).not.toBe(hash);
		expect(computeProfileHash({ ...base, os: 'linux', libc: 'glibc' })).not.toBe(hash);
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
