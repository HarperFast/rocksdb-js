// Seeded so a workload's data is identical on every run and every machine; the seed derives from
// the benchmark id, which the workload hash covers (see workload.ts).
let state = 0x9e3779b9;

export function seedRandom(seed: string | number): void {
	state = typeof seed === 'number' ? seed >>> 0 : hashSeed(seed);
}

function hashSeed(value: string): number {
	let hash = 2166136261;
	for (let i = 0; i < value.length; i++) {
		hash ^= value.charCodeAt(i);
		hash = Math.imul(hash, 16777619);
	}
	return hash >>> 0;
}

/** mulberry32: a float in [0, 1). */
export function random(): number {
	state = (state + 0x6d2b79f5) >>> 0;
	let t = state;
	t = Math.imul(t ^ (t >>> 15), t | 1);
	t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
	return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
}

const CHARS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';

export function randomString(length: number): string {
	let result = '';
	for (let i = 0; i < length; i++) {
		result += CHARS.charAt(Math.floor(random() * CHARS.length));
	}
	return result;
}

export function generateTestData(
	count: number,
	keySize: number = 20,
	valueSize: number = 100
): Array<{ key: string; value: string }> {
	const data: Array<{ key: string; value: string }> = [];
	for (let i = 0; i < count; i++) {
		const key = `key-${i.toString().padStart(10, '0')}-${randomString(keySize - 15)}`;
		data.push({ key, value: randomString(valueSize) });
	}
	return data;
}

export function generateSequentialKeys(count: number, prefix: string = 'key'): string[] {
	return Array.from({ length: count }, (_, i) => `${prefix}-${i.toString().padStart(10, '0')}`);
}

export function generateRandomKeys(count: number, keySize: number = 20): string[] {
	return Array.from({ length: count }, () => randomString(keySize));
}
