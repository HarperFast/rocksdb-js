import { seedRandom } from './data.ts';
import {
	type BenchmarkContext,
	findBenchmark,
	type RegisteredBenchmark,
	WORKER_DATA_KEY,
} from './registry.ts';
import { pathToFileURL } from 'node:url';
import { parentPort, workerData } from 'node:worker_threads';

const { id, path, suiteFile, workerId } = workerData[WORKER_DATA_KEY] as {
	id: string;
	path: string;
	suiteFile: string;
	workerId: number;
};
const port = parentPort!;

function done(): void {
	port.postMessage({ done: true });
}

function fail(error: unknown): void {
	port.postMessage({
		error: error instanceof Error ? (error.stack ?? error.message) : String(error),
	});
}

/** A failure that remembers it happened even when the thrown value is `undefined`. */
type Failure = { error: unknown } | undefined;

let entry: RegisteredBenchmark | undefined;
let ctx: BenchmarkContext | undefined;

/** Closes this worker's handle even when setup or teardown failed; siblings share the path. */
async function close(): Promise<Failure> {
	if (!entry || !ctx) {
		return undefined;
	}
	try {
		await entry.store.close(ctx.db);
	} catch (error) {
		return { error };
	}
}

try {
	// The suite registers its benchmarks in collect mode, so this finds the same definition the
	// Vitest thread is measuring.
	await import(pathToFileURL(suiteFile).href);
	entry = findBenchmark(id);
	seedRandom(`${id}#${workerId}`);
	ctx = { db: await entry.store.open(path, entry.definition.dbOptions) };
	await entry.definition.setup?.(ctx);
} catch (error) {
	await close();
	fail(error);
	process.exit(1);
}

const { definition } = entry!;
port.on('message', async (message: 'bench' | 'teardown') => {
	if (message === 'bench') {
		try {
			await definition.bench(ctx!);
			done();
		} catch (error) {
			fail(error);
		}
		return;
	}
	let failure: Failure;
	try {
		await definition.teardown?.(ctx!);
	} catch (error) {
		failure = { error };
	}
	const closeFailure = await close();
	failure ??= closeFailure;
	if (failure) {
		fail(failure.error);
		process.exit(1);
	}
	done();
	port.close();
});
done();
