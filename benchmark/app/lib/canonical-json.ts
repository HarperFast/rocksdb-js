import { createHash } from 'node:crypto';

/**
 * JSON with object keys sorted by UTF-16 code unit at every depth and arrays in order, so two
 * documents that differ only in key order serialize identically.
 */
export function canonicalJson(value: unknown): string {
	if (Array.isArray(value)) {
		return `[${value.map(canonicalJson).join(',')}]`;
	}
	if (value !== null && typeof value === 'object') {
		const record = value as Record<string, unknown>;
		// The default sort compares UTF-16 code units.
		const keys = Object.keys(record).sort();
		return `{${keys.map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(',')}}`;
	}
	if (
		value === undefined ||
		typeof value === 'function' ||
		typeof value === 'symbol' ||
		typeof value === 'bigint' ||
		(typeof value === 'number' && !Number.isFinite(value))
	) {
		throw new TypeError(`Cannot canonicalize ${String(value)}`);
	}
	return JSON.stringify(value);
}

/** A run's id: the same user submitting the same document gets the same id; another user, another id. */
export function runKey(githubId: number, document: unknown): string {
	return createHash('sha256')
		.update(`${githubId}\n${canonicalJson(document)}`)
		.digest('hex');
}
