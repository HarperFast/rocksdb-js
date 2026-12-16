import { RocksDatabase } from '../../src/index.ts';
import { provider } from '../lib/record-filter-provider.ts';
import { parentPort, workerData } from 'node:worker_threads';

if (!parentPort) throw new Error('Compaction filter worker requires a parent port');

// This env makes its own external; the provider interns the struct behind it per process.
try {
	const db = RocksDatabase.open(workerData.path, {
		encoding: false,
		compactionFilter: { native: provider.filter(workerData.filterId, workerData.filterOptions) },
	});
	db.close();
	parentPort.postMessage({ opened: true });
} catch (error) {
	parentPort.postMessage({ code: (error as { code?: string }).code, message: String(error) });
}
