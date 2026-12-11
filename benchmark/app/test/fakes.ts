/** In-memory stand-ins for the app's Harper-backed stores. */
import type { TokenStore } from '../lib/exchange.ts';
import type { CounterStore } from '../lib/rate-limit.ts';
import type { RunRecord } from '../lib/runs.ts';
import type { ManifestCache, RunStore } from '../lib/submit.ts';
import { isActive, type TokenRecord } from '../lib/tokens.ts';

export function memoryCounters(): CounterStore & { counts: Map<string, number> } {
	const counts = new Map<string, number>();
	return {
		counts,
		async reserve(key, limit) {
			const count = counts.get(key) ?? 0;
			if (count >= limit) {
				return false;
			}
			counts.set(key, count + 1);
			return true;
		},
	};
}

export function memoryTokens(): TokenStore & { records: TokenRecord[] } {
	const records: TokenRecord[] = [];
	const activeCount = async (githubId: number, now: number) =>
		records.filter((record) => record.githubId === githubId && isActive(record, now)).length;
	return {
		records,
		activeCount,
		async create(record, limit, now) {
			if ((await activeCount(record.githubId, now)) >= limit) {
				return false;
			}
			records.push(record);
			return true;
		},
		async replaceAll(record, now) {
			for (const existing of records) {
				if (existing.githubId === record.githubId && isActive(existing, now)) {
					existing.revokedAt = now;
				}
			}
			records.push(record);
		},
	};
}

export function memoryRuns(): RunStore & {
	records: Map<string, RunRecord>;
	documents: Map<string, unknown>;
} {
	const records = new Map<string, RunRecord>();
	const documents = new Map<string, unknown>();
	return {
		records,
		documents,
		async exists(id) {
			return records.has(id);
		},
		async admit(record, document) {
			if (records.has(record.id)) {
				return false;
			}
			records.set(record.id, record);
			documents.set(record.id, document);
			return true;
		},
	};
}

export function memoryManifests(): ManifestCache & { entries: Map<string, unknown> } {
	const entries = new Map<string, any>();
	return {
		entries,
		async get(version) {
			return entries.get(version)?.manifest;
		},
		async put(version, manifest, integrity, fetchedAt) {
			entries.set(version, { manifest, integrity, fetchedAt });
		},
	};
}
