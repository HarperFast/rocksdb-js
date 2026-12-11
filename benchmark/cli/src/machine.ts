import { childEnv } from './config.ts';
import { syncDirectory, writeNewFileSynced } from './fs.ts';
import { spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import {
	closeSync,
	existsSync,
	linkSync,
	openSync,
	readSync,
	mkdirSync,
	readdirSync,
	readFileSync,
	rmSync,
	statfsSync,
} from 'node:fs';
import os from 'node:os';
import { join } from 'node:path';

export interface Machine {
	profileHash: string;
	machineId: string;
	os: NodeJS.Platform;
	osRelease: string;
	arch: string;
	libc: 'glibc' | 'musl' | null;
	cpuModel: string;
	cpuCores: number;
	memoryBytes: number;
	storage: { fsType: string; device: 'internal' | 'external' | 'unknown' };
	power: { onAC: boolean | null; lowPowerMode: boolean | null };
}

const LINUX_FS_TYPES: Record<number, string> = {
	0xef53: 'ext4',
	0x58465342: 'xfs',
	0x9123683e: 'btrfs',
	0x2fc12fc1: 'zfs',
	0x794c7630: 'overlay',
	0x01021994: 'tmpfs',
	0x858458f6: 'ramfs',
	0x6969: 'nfs',
	0x5346544e: 'ntfs',
};

function run(command: string, args: string[]): string {
	const result = spawnSync(command, args, { encoding: 'utf8', env: childEnv(), timeout: 5000 });
	return result.status === 0 ? result.stdout : '';
}

function detectLibc(): Machine['libc'] {
	if (process.platform !== 'linux') {
		return null;
	}
	const header = (process.report?.getReport() as any)?.header;
	if (header?.glibcVersionRuntime) {
		return 'glibc';
	}
	// Bun's report has no glibc field; the runtime binary's ELF interpreter names its libc.
	try {
		const fd = openSync(process.execPath, 'r');
		try {
			const header = Buffer.alloc(4096);
			const text = header.subarray(0, readSync(fd, header, 0, header.length, 0)).toString('latin1');
			if (text.includes('ld-musl-')) {
				return 'musl';
			}
			if (text.includes('ld-linux')) {
				return 'glibc';
			}
		} finally {
			closeSync(fd);
		}
	} catch {}
	// glibc is the common case; a musl loader alone is no proof, since glibc hosts can install one.
	return 'glibc';
}

function detectStorage(dataDir: string): Machine['storage'] {
	if (process.platform === 'linux') {
		const type = statfsSync(dataDir).type;
		return { fsType: LINUX_FS_TYPES[type] ?? `0x${type.toString(16)}`, device: 'unknown' };
	}
	if (process.platform === 'darwin') {
		// The device column, because a mount point can contain spaces.
		const device = run('df', ['-P', dataDir]).trim().split('\n').pop()?.split(/\s+/)[0];
		const info = device ? run('diskutil', ['info', device]) : '';
		const fsType = /Type \(Bundle\):\s+(\S+)/.exec(info)?.[1] ?? 'unknown';
		const location = /Device Location:\s+(\S+)/.exec(info)?.[1]?.toLowerCase();
		return {
			fsType,
			device: location === 'internal' || location === 'external' ? location : 'unknown',
		};
	}
	return { fsType: 'unknown', device: 'unknown' };
}

export function detectPower(): Machine['power'] {
	if (process.platform === 'darwin') {
		const battery = run('pmset', ['-g', 'batt']);
		const settings = run('pmset', ['-g']);
		// Older macOS reports `lowpowermode`; newer reports `powermode`, where 1 is low power.
		const lowPower = /^\s*(?:lowpowermode|powermode)\s+(\d)/m.exec(settings)?.[1];
		return {
			onAC: battery.includes("'AC Power'")
				? true
				: battery.includes("'Battery Power'")
					? false
					: null,
			lowPowerMode: lowPower === undefined ? null : lowPower === '1',
		};
	}
	if (process.platform === 'linux') {
		return detectLinuxPower('/sys/class/power_supply');
	}
	return { onAC: null, lowPowerMode: null };
}

export function detectLinuxPower(supplies: string): Machine['power'] {
	let names: string[] = [];
	try {
		names = readdirSync(supplies);
	} catch {}
	let onAC: boolean | null = null;
	let discharging = false;
	for (const name of names) {
		try {
			const read = (file: string) => readFileSync(join(supplies, name, file), 'utf8').trim();
			// A wireless mouse or keyboard battery; a supply without a scope file is the system's.
			if (existsSync(join(supplies, name, 'scope')) && read('scope') === 'Device') {
				continue;
			}
			const type = read('type');
			if (type === 'Battery') {
				discharging ||= read('status') === 'Discharging';
			} else if (type === 'Mains') {
				const online = read('online');
				if (online === '1') onAC = true;
				else if (online === '0') onAC ??= false;
			}
		} catch {}
	}
	// A discharging battery is evidence of battery use even if an adapter reports online.
	return { onAC: discharging ? false : onAC, lowPowerMode: null };
}

/** The worse of two power readings, flag by flag: battery or low-power mode at either one wins. */
export function mergePower(a: Machine['power'], b: Machine['power']): Machine['power'] {
	return {
		onAC: a.onAC === false || b.onAC === false ? false : (a.onAC ?? b.onAC),
		lowPowerMode: a.lowPowerMode || b.lowPowerMode ? true : (a.lowPowerMode ?? b.lowPowerMode),
	};
}

/**
 * The fields that make two machines comparable. The OS release and power state are recorded but
 * not hashed: an OS update or unplugging the laptop does not make it different hardware.
 */
export function computeProfileHash(machine: Omit<Machine, 'profileHash' | 'machineId'>): string {
	const profile = {
		os: machine.os,
		arch: machine.arch,
		libc: machine.libc,
		cpuModel: machine.cpuModel.trim(),
		cpuCores: machine.cpuCores,
		memoryGiB: Math.round(machine.memoryBytes / 1024 ** 3),
		fsType: machine.storage.fsType,
		device: machine.storage.device,
	};
	return createHash('sha256').update(JSON.stringify(profile)).digest('hex');
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** A random id kept in the config directory, so runs from one machine can be told apart from runs on identical hardware. */
export function loadMachineId(configDir: string): string {
	const file = join(configDir, 'machine-id');
	try {
		const id = readFileSync(file, 'utf8').trim();
		if (UUID.test(id)) {
			return id;
		}
	} catch {}
	const id = randomUUID();
	mkdirSync(configDir, { recursive: true, mode: 0o700 });
	// Written to a temporary file and linked into place, so a concurrent first run never reads
	// the file half-written; the link fails if that run got there first.
	const temp = `${file}.${randomUUID()}.tmp`;
	// Synced first: a power loss after the link must not leave an empty id that every run refuses.
	try {
		writeNewFileSynced(temp, `${id}\n`, 0o600);
		linkSync(temp, file);
		syncDirectory(configDir);
		return id;
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== 'EEXIST') {
			throw error;
		}
	} finally {
		try {
			rmSync(temp, { force: true });
		} catch {}
	}
	const existing = readFileSync(file, 'utf8').trim();
	if (!UUID.test(existing)) {
		// Repairing it here could hand two concurrent runs different ids.
		throw new Error(`${file} does not hold a machine id; delete it and run again`);
	}
	return existing;
}

export function detectMachine(dataDir: string, configDir: string): Machine {
	const cpus = os.cpus();
	const machine = {
		os: process.platform,
		osRelease: os.release(),
		arch: process.arch,
		libc: detectLibc(),
		cpuModel: cpus[0]?.model ?? 'unknown',
		cpuCores: cpus.length || os.availableParallelism(),
		memoryBytes: os.totalmem(),
		storage: detectStorage(dataDir),
		power: detectPower(),
	};
	return {
		...machine,
		profileHash: computeProfileHash(machine),
		machineId: loadMachineId(configDir),
	};
}
