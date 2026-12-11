import { once } from 'node:events';
import { Parser, type ReadEntry } from 'tar';

/**
 * Compressed bytes per parser write. Inflation happens synchronously inside each write, so this
 * bounds what one write can expand to (deflate tops out near 1032:1) before the caps are checked.
 */
const CHUNK_BYTES = 16 * 1024;

export interface TarLimits {
	maxEntries: number;
	/** Cap on the sum of every entry's declared size, the decompressed bytes the parser walks. */
	maxTotalBytes: number;
	maxEntryBytes: number;
}

export class TarballError extends Error {
	constructor(message: string, options?: ErrorOptions) {
		super(message, options);
		this.name = 'TarballError';
	}
}

/**
 * Undefined when the archive has no such regular file. The parser resolves PAX and GNU long names,
 * so `path` is the full entry path. An archive holding `path` more than once is refused.
 */
export function readTarEntry(
	archive: Buffer,
	path: string,
	limits: TarLimits
): Promise<Buffer | undefined> {
	return new Promise((resolve, reject) => {
		let entries = 0;
		let totalBytes = 0;
		let found: Buffer | undefined;
		let matches = 0;
		let settled = false;
		const stop = new AbortController();
		const fail = (error: Error): void => {
			if (settled) {
				return;
			}
			settled = true;
			stop.abort();
			parser.abort(error);
			reject(
				error instanceof TarballError ? error : new TarballError(error.message, { cause: error })
			);
		};
		const parser = new Parser({
			strict: true,
			onReadEntry(entry: ReadEntry) {
				entries++;
				totalBytes += entry.size;
				if (entries > limits.maxEntries) {
					return fail(new TarballError(`The archive has more than ${limits.maxEntries} entries`));
				}
				if (totalBytes > limits.maxTotalBytes) {
					return fail(new TarballError(`The archive expands past ${limits.maxTotalBytes} bytes`));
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
				entry.on('data', (chunk: Buffer) => chunks.push(chunk));
				entry.on('end', () => {
					found = Buffer.concat(chunks);
				});
			},
		});
		parser.on('error', fail);
		parser.on('end', () => {
			if (!settled) {
				settled = true;
				stop.abort();
				resolve(found);
			}
		});
		feed(parser, archive, stop.signal).catch(fail);
	});
}

/** Stops once `stopped` aborts, so a cap that trips leaves the rest of the archive uninflated. */
async function feed(parser: Parser, archive: Buffer, stopped: AbortSignal): Promise<void> {
	for (let offset = 0; offset < archive.length && !stopped.aborted; offset += CHUNK_BYTES) {
		if (!parser.write(archive.subarray(offset, offset + CHUNK_BYTES)) && !stopped.aborted) {
			try {
				await once(parser, 'drain', { signal: stopped });
			} catch (error) {
				if (stopped.aborted) {
					return;
				}
				throw error;
			}
		}
	}
	if (!stopped.aborted) {
		parser.end();
	}
}
