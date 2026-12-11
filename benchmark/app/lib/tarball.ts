import { Parser, type ReadEntry } from 'tar';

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
 * Reads one regular file from a (gzipped) tar archive, or resolves undefined when the archive has no
 * such file. PAX and GNU long names are resolved by the parser, so `path` is the full entry path.
 * The archive is refused past the entry and size caps, and when it holds `path` more than once.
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
		const fail = (error: Error): void => {
			if (settled) {
				return;
			}
			settled = true;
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
				resolve(found);
			}
		});
		parser.end(archive);
	});
}
