import { RocksDatabase, Transaction } from '../../src/index.ts';
import { forceAsyncExceptionForTesting, forceTryAgainForTesting } from '../../src/load-binding.ts';
import assert from 'node:assert/strict';

const [path, commitKind] = process.argv.slice(2);
assert.ok(commitKind === 'async' || commitKind === 'sync');
const db = RocksDatabase.open(path, { encoding: false });

const txn = new Transaction(db.store);
txn.putSync(Buffer.from('a'), Buffer.from('1'));
// The forced TryAgain sends the commit through resetTransaction(), which then fails to allocate.
forceTryAgainForTesting(1);
forceAsyncExceptionForTesting(9, 1);
if (commitKind === 'async') {
	await assert.rejects(txn.commit(), { code: 'ERR_OUT_OF_MEMORY' });
} else {
	assert.throws(() => txn.commitSync(), { code: 'ERR_OUT_OF_MEMORY' });
}
forceAsyncExceptionForTesting(0, 0);
forceTryAgainForTesting(0);

// The handle must still own a live transaction: abort frees it once, and the close drain finishes.
txn.abort();
const next = new Transaction(db.store);
next.putSync(Buffer.from('b'), Buffer.from('2'));
await next.commit();
assert.deepEqual(db.getSync(Buffer.from('b')), Buffer.from('2'));
db.close();
console.log(JSON.stringify({ ok: true }));
