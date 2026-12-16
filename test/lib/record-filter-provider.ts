import { randomBytes } from 'node:crypto';
import { createRequire } from 'node:module';

/**
 * The record filter provider test addon (`test/fixtures/record-filter-provider`), which
 * `test/global-setup.ts` builds. It stands in for another application's addon: it knows a value
 * header and hands rocksdb-js a filter through the C contract alone. No `src` import here, so
 * workers and child fixtures can load it.
 */
export type ProviderFilterOptions =
	| {
			mode?: 'header';
			expiration?: boolean;
			expirationGraceMs?: number;
			tombstone?: boolean;
			tombstoneRetentionMs?: number;
			excludeFlags?: number;
	  }
	| { mode: 'constant'; deadline: number }
	| { mode: 'keyPrefix'; keyPrefix: Buffer; deadline?: number };

export type ProviderStats = {
	calls: number;
	/** Externals for this filter that have been garbage collected. */
	collected: number;
	emptyValues: number;
	maxConcurrent: number;
	threads: number;
};

export type MalformedKind =
	| 'untagged'
	| 'wrongTag'
	| 'taggedObject'
	| 'nullPointer'
	| 'abiVersion'
	| 'reserved'
	| 'noRemovableAfter';

export interface RecordFilterProvider {
	/**
	 * The filter interned under `id` for the whole process, created from `options` on first use.
	 * Each call returns a new external for that one struct.
	 */
	filter(id: string, options?: ProviderFilterOptions): object;
	/** By external, or by id, which creates no external. */
	stats(filter: object | string): ProviderStats;
	malformed(kind: MalformedKind): object;
}

export const provider: RecordFilterProvider = createRequire(import.meta.url)(
	'../fixtures/record-filter-provider/build/Release/record_filter_provider.node'
);

export const HEADER_TAG = 0x0e;
export const HEADER_EXPIRATION_FLAG = 0x10;
export const HEADER_TOMBSTONE_FLAG = 0x80000;
export const DAY: number = 24 * 60 * 60 * 1000;

export function uniqueFilterId(): string {
	return `filter-${randomBytes(8).toString('hex')}`;
}

/**
 * A filter no other test shares, so its `stats()` count only the caller's compactions.
 */
export function newFilter(options?: ProviderFilterOptions): object {
	return provider.filter(uniqueFilterId(), options);
}

export type RecordFields = {
	version?: number;
	flags?: number;
	expiresAt?: number;
	tag?: number;
	bodySize?: number;
	bodyByte?: number;
};

export function record({
	version = Date.now(),
	flags = 0,
	expiresAt,
	tag = HEADER_TAG,
	bodySize = 4,
	bodyByte = 0xab,
}: RecordFields = {}): Buffer {
	const hasExpiry = expiresAt !== undefined;
	const header = Buffer.alloc(hasExpiry ? 20 : 12);
	header.writeDoubleBE(version, 0);
	header.writeUInt32BE(
		(((tag << 24) >>> 0) | flags | (hasExpiry ? HEADER_EXPIRATION_FLAG : 0)) >>> 0,
		8
	);
	if (hasExpiry) {
		header.writeDoubleBE(expiresAt, 12);
	}
	return Buffer.concat([header, Buffer.alloc(bodySize, bodyByte)]);
}

export const expired = (fields: RecordFields = {}): Buffer =>
	record({ expiresAt: Date.now() - DAY, ...fields });

export const live = (fields: RecordFields = {}): Buffer =>
	record({ expiresAt: Date.now() + DAY, ...fields });

export const tombstone = (ageMs: number, fields: RecordFields = {}): Buffer =>
	record({
		version: Date.now() - ageMs,
		flags: HEADER_TOMBSTONE_FLAG,
		bodySize: 1,
		bodyByte: 0xc0,
		...fields,
	});
