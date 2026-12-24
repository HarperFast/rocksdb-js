import { once } from 'node:events';
import { Transform, type TransformCallback } from 'node:stream';
import { createGunzip } from 'node:zlib';
import { Parser, type ReadEntry } from 'tar';

/**
 * Compressed bytes per write. Inflation happens in the gunzip stage, whose output is counted before
 * the parser sees it, and back-pressure from the parser stops the feed.
 */
const CHUNK_BYTES = 16 * 1024;

// The parser would inflate a second layer itself, out of reach of the byte count.
const COMPRESSED_MAGIC = [Buffer.from([0x1f, 0x8b]), Buffer.from([0x28, 0xb5, 0x2f, 0xfd])];
const MAGIC_BYTES = Math.max(...COMPRESSED_MAGIC.map((magic) => magic.length));

export interface TarLimits {
	/** Cap on header records: entries, and PAX and GNU metadata records that have a body. */
	maxEntries: number;
	/** Cap on every inflated byte: headers, PAX and GNU metadata, padding and file data. */
	maxTotalBytes: number;
	maxEntryBytes: number;
}

export class TarballError extends Error {
	constructor(message: string, options?: ErrorOptions) {
		super(message, options);
		this.name = 'TarballError';
	}
}

function isCompressed(head: Buffer): boolean {
	return COMPRESSED_MAGIC.some((magic) => magic.equals(head.subarray(0, magic.length)));
}

/**
 * Holds the first inflated bytes until the magic can be tested, since gunzip may emit them in
 * chunks as small as one byte (a member boundary).
 */
function countInflated(maxTotalBytes: number): Transform {
	let total = 0;
	let head: Buffer | undefined = Buffer.alloc(0);
	return new Transform({
		transform(chunk: Buffer, _encoding: BufferEncoding, callback: TransformCallback) {
			total += chunk.length;
			if (total > maxTotalBytes) {
				return callback(new TarballError(`The archive expands past ${maxTotalBytes} bytes`));
			}
			if (head === undefined) {
				return callback(null, chunk);
			}
			head = Buffer.concat([head, chunk]);
			if (head.length < MAGIC_BYTES) {
				return callback();
			}
			const held = head;
			head = undefined;
			callback(
				isCompressed(held) ? new TarballError('The archive is compressed more than once') : null,
				held
			);
		},
		flush(callback: TransformCallback) {
			const held = head;
			head = undefined;
			if (held && isCompressed(held)) {
				return callback(new TarballError('The archive is compressed more than once'));
			}
			callback(null, held?.length ? held : undefined);
		},
	});
}

/**
 * Undefined when the gzipped archive has no such regular file. The parser resolves PAX and GNU long
 * names, so `path` is the full entry path. An archive holding `path` more than once is refused.
 */
export function readTarEntry(
	archive: Buffer,
	path: string,
	limits: TarLimits
): Promise<Buffer | undefined> {
	return new Promise((resolve, reject) => {
		let entries = 0;
		let found: Buffer | undefined;
		let matches = 0;
		let settled = false;
		const stop = new AbortController();
		const gunzip = createGunzip();
		const inflated = countInflated(limits.maxTotalBytes);
		const fail = (error: Error): void => {
			if (settled) {
				return;
			}
			settled = true;
			stop.abort();
			gunzip.destroy();
			inflated.destroy();
			parser.abort(error);
			reject(
				error instanceof TarballError ? error : new TarballError(error.message, { cause: error })
			);
		};
		const countEntry = (): boolean => {
			if (settled) {
				return false;
			}
			if (++entries > limits.maxEntries) {
				fail(new TarballError(`The archive has more than ${limits.maxEntries} entries`));
				return false;
			}
			return true;
		};
		const parser = new Parser({
			strict: true,
			onReadEntry(entry: ReadEntry) {
				if (!countEntry()) {
					entry.resume();
					return;
				}
				if (entry.path !== path) {
					entry.resume();
					return;
				}
				matches++;
				if (matches > 1) {
					return fail(new TarballError(`The archive holds ${path} more than once`));
				}
				if (entry.type !== 'File') {
					return fail(new TarballError(`${path} is not a regular file`));
				}
				if (entry.size > limits.maxEntryBytes) {
					return fail(new TarballError(`${path} is larger than ${limits.maxEntryBytes} bytes`));
				}
				const chunks: Buffer[] = [];
				entry.on('data', (chunk: Buffer) => {
					if (!settled) {
						chunks.push(chunk);
					}
				});
				entry.on('end', () => {
					if (!settled) {
						found = Buffer.concat(chunks);
					}
				});
			},
		});
		// PAX and GNU records with a body; an empty one emits nothing and only costs its 512 bytes.
		parser.on('meta', countEntry);
		parser.on('ignoredEntry', countEntry);
		gunzip.on('error', fail);
		inflated.on('error', fail);
		parser.on('error', fail);
		parser.on('end', () => {
			if (!settled) {
				settled = true;
				stop.abort();
				resolve(found);
			}
		});
		gunzip.pipe(inflated).pipe(parser);
		feed(gunzip, archive, stop.signal).catch(fail);
	});
}

/** A cap that trips leaves the rest of the archive uninflated. */
async function feed(
	gunzip: NodeJS.WritableStream,
	archive: Buffer,
	stopped: AbortSignal
): Promise<void> {
	for (let offset = 0; offset < archive.length && !stopped.aborted; offset += CHUNK_BYTES) {
		if (!gunzip.write(archive.subarray(offset, offset + CHUNK_BYTES)) && !stopped.aborted) {
			try {
				await once(gunzip, 'drain', { signal: stopped });
			} catch (error) {
				if (stopped.aborted) {
					return;
				}
				throw error;
			}
		}
	}
	if (!stopped.aborted) {
		gunzip.end();
	}
}
