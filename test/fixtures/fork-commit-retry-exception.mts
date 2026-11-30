import { RocksDatabase, Transaction } from '../../src/index.ts';
import {
	forceAsyncExceptionForTesting,
	getCommitParkedDeliveriesForTesting,
} from '../../src/load-binding.ts';
import assert from 'node:assert/strict';

const [path, stageArg, retiredArg] = process.argv.slice(2);
const stage = Number(stageArg);
assert.ok(stage === 6 || stage === 7);
const retired = retiredArg === 'true';
RocksDatabase.config({ commitThreads: 1 });
const db = RocksDatabase.open(path, { encoding: false, verificationTable: true });
const value = (version: number) => {
	const buffer = Buffer.alloc(16);
	buffer.writeDoubleBE(version);
	return buffer;
};
const key = Buffer.from('retry-exception');
db.putSync(key, value(1.6e12));
db.populateVersion(key, 1.6e12);
assert.ok(db.verifyVersion(key, 1.6e12));
const holder = new Transaction(db.store, { coordinatedRetry: true });
holder.putSync(key, value(2.1e12));
const conflict = new Transaction(db.store, { coordinatedRetry: true });
conflict.getSync(key);
db.putSync(key, value(2.2e12));
conflict.putSync(key, value(2.3e12));
const next = new Transaction(db.store);
next.putSync(Buffer.from('next'), value(3e12));

forceAsyncExceptionForTesting(stage, 1);
const rejected = assert.rejects(conflict.commit(), { code: 'ERR_OUT_OF_MEMORY' });
const settled = next.commit();
await Promise.all([rejected, settled]);
forceAsyncExceptionForTesting(0, 0);
assert.equal(getCommitParkedDeliveriesForTesting() > 0, retired);
assert.deepEqual(db.getSync(Buffer.from('next')), value(3e12));
conflict.abort();
holder.abort();
db.close();
console.log(JSON.stringify({ ok: true }));
