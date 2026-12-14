// A log whose transactions write nothing to the database: six commits are reported by flush(), one
// more follows, then SIGKILL before any close. The positions the parent must find are written to a
// file outside the database before the kill.
import { RocksDatabase } from '../../src/index.ts';
import { writeFileSync, writeSync } from 'node:fs';

const [dbPath, expectedPath] = process.argv.slice(2);
const db = RocksDatabase.open(dbPath, {
	transactionLogOptions: { events: { retention: '1h', maxSize: 400 } },
});
const log = db.useLog('events');
const commit = () =>
	db.transaction((txn) => {
		log.addEntry(Buffer.alloc(150, 1), txn.id);
	});
for (let i = 0; i < 6; i++) {
	await commit();
}
await db.flush();
const flushed = log.getStats().lastFlushedPosition;
await commit();
const next = log.getStats().nextLogPosition;
if (flushed.sequence < 2 || next.sequence <= flushed.sequence) {
	throw new Error(`Unexpected positions: ${JSON.stringify({ flushed, next })}`);
}
writeFileSync(expectedPath, JSON.stringify({ flushed, next }));
writeSync(1, 'ready\n');
process.kill(process.pid, 'SIGKILL');
