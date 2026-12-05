import { RocksDatabase } from '../../src/index.ts';
import { isFlushDropLatchParkedForTesting } from '../../src/load-binding.ts';
import { parentPort, workerData } from 'node:worker_threads';

if (!parentPort) throw new Error('Flush-drop worker requires a parent port');
const port = parentPort;
const doomed = RocksDatabase.open(workerData.path, { name: workerData.name ?? 'doomed' });
port.postMessage({ ready: true });

// The parent's JS thread is parked in flushSync(), so this env waits for the latch itself.
port.once('message', () => {
	try {
		const deadline = Date.now() + 5_000;
		const pause = new Int32Array(new SharedArrayBuffer(4));
		while (!isFlushDropLatchParkedForTesting()) {
			if (Date.now() >= deadline)
				throw new Error('The flush never parked after its column snapshot');
			Atomics.wait(pause, 0, 0, 1);
		}
		doomed.dropSync();
		port.postMessage({ dropped: true });
	} catch (error) {
		port.postMessage({ error: error instanceof Error ? error.message : String(error) });
	}
});
