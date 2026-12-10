import { RocksDatabase } from '../../src/index.ts';
import { parentPort, workerData } from 'node:worker_threads';

const db = RocksDatabase.open(workerData.path);
const log = db.useLog(workerData.log);
const stats = log.getStats();
const lastCommitted = log.getLastCommitted();
db.close();
parentPort?.postMessage({ stats, lastCommitted });
