import { RocksDatabase } from '../../src/index.ts';
import { parentPort, workerData } from 'node:worker_threads';

const db = RocksDatabase.open(workerData.path);
const stats = db.useLog(workerData.log).getStats();
db.close();
parentPort?.postMessage(stats);
