import type { ResultDocument } from '../lib/documents.ts';
import type { TokenStore } from '../lib/exchange.ts';
import type { CounterStore } from '../lib/rate-limit.ts';
import type { RunRecord } from '../lib/runs.ts';
import type { ManifestCache, RunStore } from '../lib/submit.ts';
import { isActive, type TokenRecord } from '../lib/tokens.ts';
import type { StatusQuery } from '../shared/contract.ts';
import type { RuleManifest } from '../shared/rules.ts';
import { tables, transaction } from 'harper';
import { setTimeout as sleep } from 'node:timers/promises';

type Context = Record<string, unknown>;

interface TableApi<T> {
	get(id: string, context: Context): Promise<T | null | undefined>;
	put(record: T, context: Context): Promise<unknown>;
	patch(id: string, update: Partial<T>, context: Context): Promise<unknown>;
	search(query: object, context: Context): AsyncIterable<T>;
	lock(id: string, options: undefined, context: Context): Promise<unknown>;
}

interface RateLimitRecord {
	id: string;
	count: number;
}

interface RunDocumentRecord {
	id: string;
	document: ResultDocument;
}

interface SuiteManifestRecord {
	id: string;
	manifest: RuleManifest;
	integrity: string;
	fetchedAt: number;
}

// Test only: holds each locked read-then-write open this long, so a test can show that concurrent
// holders on other threads wait rather than read the same state.
const CRITICAL_SECTION_DELAY_MS = Number(process.env.BENCH_TEST_CRITICAL_SECTION_DELAY_MS) || 0;

function criticalSection(): Promise<void> | undefined {
	return CRITICAL_SECTION_DELAY_MS > 0 ? sleep(CRITICAL_SECTION_DELAY_MS) : undefined;
}

function table<T>(name: string): TableApi<T> {
	const resolved = tables[name];
	if (!resolved) {
		throw new Error(`Table ${name} is not defined; check schema.graphql`);
	}
	return resolved as unknown as TableApi<T>;
}

const runs = () => table<RunRecord>('Run');
const runDocuments = () => table<RunDocumentRecord>('RunDocument');
const suiteManifests = () => table<SuiteManifestRecord>('SuiteManifest');
const tokens = () => table<TokenRecord>('Token');
const rateLimits = () => table<RateLimitRecord>('RateLimit');

/**
 * Runs `callback` in a transaction with a fresh context, never the request's: Harper authorizes the
 * first table call made with the request context against the caller's role, and the submitter role
 * grants nothing. The transaction commits on its own, so a quota reservation stands even when the
 * request it admitted later fails. Every table call in this module goes through here.
 */
export function inTransaction<T>(callback: (context: Context) => Promise<T>): Promise<T> {
	const context: Context = {};
	return transaction(context, () => callback(context));
}

/**
 * Runs `callback` holding Harper's record lock on `id` of `RateLimit`, which excludes every other
 * holder of that id across this node's worker threads (and across the cluster when the database
 * replicates). The lock is taken first in the transaction, so the reads after it see what the
 * previous holder committed.
 */
function underLock<T>(id: string, callback: (context: Context) => Promise<T>): Promise<T> {
	return inTransaction(async (context) => {
		await rateLimits().lock(id, undefined, context);
		return callback(context);
	});
}

export const counters: CounterStore = {
	reserve(key, limit) {
		return underLock(key, async (context) => {
			const count = (await rateLimits().get(key, context))?.count ?? 0;
			if (count >= limit) {
				return false;
			}
			await criticalSection();
			await rateLimits().put({ id: key, count: count + 1 }, context);
			return true;
		});
	},
};

async function activeTokenIds(githubId: number, now: number, context: Context): Promise<string[]> {
	const ids: string[] = [];
	for await (const token of tokens().search(
		{ conditions: [{ attribute: 'githubId', value: githubId }] },
		context
	)) {
		if (isActive(token, now)) {
			ids.push(token.id);
		}
	}
	return ids;
}

export const tokenStore: TokenStore & {
	get(id: string): Promise<TokenRecord | undefined>;
	touch(id: string, now: number): Promise<void>;
	revoke(id: string, now: number): Promise<void>;
} = {
	get(id) {
		return inTransaction(async (context) => (await tokens().get(id, context)) ?? undefined);
	},
	// Partial writes, so a concurrent revocation and last-use update both survive.
	async touch(id, now) {
		await inTransaction((context) => tokens().patch(id, { lastUsedAt: now }, context));
	},
	async revoke(id, now) {
		await inTransaction((context) => tokens().patch(id, { revokedAt: now }, context));
	},
	activeCount(githubId, now) {
		return inTransaction(async (context) => (await activeTokenIds(githubId, now, context)).length);
	},
	create(record, limit, now) {
		return underLock(`token-cap:${record.githubId}`, async (context) => {
			if ((await activeTokenIds(record.githubId, now, context)).length >= limit) {
				return false;
			}
			await criticalSection();
			await tokens().put(record, context);
			return true;
		});
	},
	replaceAll(record, now) {
		return underLock(`token-cap:${record.githubId}`, async (context) => {
			for (const id of await activeTokenIds(record.githubId, now, context)) {
				await tokens().patch(id, { revokedAt: now }, context);
			}
			await criticalSection();
			await tokens().put(record, context);
		});
	},
};

export const runStore: RunStore & {
	get(id: string): Promise<RunRecord | undefined>;
	setHidden(id: string, hidden: boolean): Promise<void>;
	candidates(query: StatusQuery, version: string, context: Context): AsyncIterable<RunRecord>;
} = {
	async exists(id) {
		return (await runStore.get(id)) !== undefined;
	},
	get(id) {
		return inTransaction(async (context) => (await runs().get(id, context)) ?? undefined);
	},
	admit(record, document) {
		return inTransaction(async (context) => {
			await runs().lock(record.id, undefined, context);
			if (await runs().get(record.id, context)) {
				return false;
			}
			await criticalSection();
			await runs().put(record, context);
			await runDocuments().put({ id: record.id, document }, context);
			return true;
		});
	},
	async setHidden(id, hidden) {
		await inTransaction((context) => runs().patch(id, { hidden }, context));
	},
	candidates(query, version, context) {
		const conditions: object[] = [
			{ attribute: 'githubId', value: query.githubId },
			{ attribute: 'rocksdbJsVersion', value: version },
			{ attribute: 'runtimeName', value: query.runtime },
		];
		if (query.profileHash) {
			conditions.push({ attribute: 'profileHash', value: query.profileHash });
		}
		return runs().search(
			{ conditions, sort: { attribute: 'submittedAt', descending: true } },
			context
		);
	},
};

export const manifestCache: ManifestCache = {
	get(version) {
		return inTransaction(
			async (context) => (await suiteManifests().get(version, context))?.manifest ?? undefined
		);
	},
	async put(version, manifest, integrity, fetchedAt) {
		await inTransaction((context) =>
			suiteManifests().put({ id: version, manifest, integrity, fetchedAt }, context)
		);
	},
};
