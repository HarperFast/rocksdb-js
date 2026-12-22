import { RocksDatabase } from '../../src/index.ts';
import { createRequire } from 'node:module';
import { parentPort, workerData } from 'node:worker_threads';

if (!parentPort) throw new Error('Compaction filter provider worker requires a parent port');

// Only this worker loads the provider, so it is unloaded when the worker exits.
const provider: { filter(): object } = createRequire(import.meta.url)(
	'../fixtures/record-filter-provider/build/Release/record_filter_unloadable_provider.node'
);
try {
	const db = RocksDatabase.open(workerData.path, {
		encoding: false,
		compactionFilter: { native: provider.filter() },
	});
	db.close();
	parentPort.postMessage({ opened: true });
} catch (error) {
	parentPort.postMessage({ opened: false, code: (error as { code?: string }).code ?? null });
}
