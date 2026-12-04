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

function reply(error?: unknown): void {
	port.postMessage(
		error === undefined
			? { done: true }
			: { error: error instanceof Error ? (error.stack ?? error.message) : String(error) }
	);
}

let entry: RegisteredBenchmark | undefined;
let ctx: BenchmarkContext | undefined;

/** Closes this worker's handle even when setup or teardown failed; siblings share the path. */
async function close(): Promise<unknown> {
	if (!entry || !ctx) {
		return undefined;
	}
	try {
		await entry.store.close(ctx.db);
	} catch (error) {
		return error;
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
	reply(error);
	process.exit(1);
}

const { definition } = entry!;
port.on('message', async (message: 'bench' | 'teardown') => {
	if (message === 'bench') {
		try {
			await definition.bench(ctx!);
			reply();
		} catch (error) {
			reply(error);
		}
		return;
	}
	let failure: unknown;
	try {
		await definition.teardown?.(ctx!);
	} catch (error) {
		failure = error;
	}
	const closeError = await close();
	failure ??= closeError;
	if (failure !== undefined) {
		reply(failure);
		process.exit(1);
	}
	reply();
	port.close();
});
reply();
