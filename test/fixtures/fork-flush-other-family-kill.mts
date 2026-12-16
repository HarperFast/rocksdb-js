// Killed rather than closed, and written without the WAL: a close or a WAL replay would keep the
// put whether or not the flush wrote its memtable.
import { RocksDatabase } from '../../src/index.ts';
import { writeSync } from 'node:fs';

const [dbPath] = process.argv.slice(2);
const options = { disableWAL: true };
const db = RocksDatabase.open(dbPath, {
	...options,
	transactionLogOptions: { tier: { retention: '1h', maxSize: 400 } },
});
const dictionary = RocksDatabase.open(dbPath, { ...options, name: 'dictionary' });
const log = db.useLog('tier');
await db.transaction((txn) => {
	log.addEntry(Buffer.alloc(150, 1), txn.id);
	dictionary.putSync('term', 1, { transaction: txn });
});
for (let i = 0; i < 5; i++) {
	await db.transaction((txn) => {
		log.addEntry(Buffer.alloc(150, 1), txn.id);
	});
}
await db.flush();
const { lastFlushedPosition, nextLogPosition } = log.getStats();
if (lastFlushedPosition.sequence !== nextLogPosition.sequence) {
	throw new Error(
		`Unexpected positions: ${JSON.stringify({ lastFlushedPosition, nextLogPosition })}`
	);
}
writeSync(1, 'ready\n');
process.kill(process.pid, 'SIGKILL');
