import { RocksDatabase, Transaction } from '../../src/index.ts';
import { forceAsyncExceptionForTesting, forceTryAgainForTesting } from '../../src/load-binding.ts';
import assert from 'node:assert/strict';

const [path, commitKind] = process.argv.slice(2);
assert.ok(commitKind === 'async' || commitKind === 'sync');
const db = RocksDatabase.open(path, { encoding: false });

const txn = new Transaction(db.store);
txn.putSync(Buffer.from('a'), Buffer.from('1'));
forceTryAgainForTesting(1);
forceAsyncExceptionForTesting(9, 1);
if (commitKind === 'async') {
	await assert.rejects(txn.commit(), { code: 'ERR_OUT_OF_MEMORY' });
	await assert.rejects(txn.commit(), { code: 'ERR_WRITES_ABANDONED' });
} else {
	assert.throws(() => txn.commitSync(), { code: 'ERR_OUT_OF_MEMORY' });
	assert.throws(() => txn.commitSync(), { code: 'ERR_WRITES_ABANDONED' });
}
forceAsyncExceptionForTesting(0, 0);
forceTryAgainForTesting(0);

txn.abort();
assert.equal(db.getSync(Buffer.from('a')), undefined);
const next = new Transaction(db.store);
next.putSync(Buffer.from('b'), Buffer.from('2'));
await next.commit();
assert.deepEqual(db.getSync(Buffer.from('b')), Buffer.from('2'));
db.close();
console.log(JSON.stringify({ ok: true }));
