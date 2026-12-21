// Killed rather than closed, so the write is in the WAL and in no table file.
import { RocksDatabase } from '../../src/index.ts';
import { writeSync } from 'node:fs';

const db = RocksDatabase.open(process.argv[2]);
db.putSync('key', 'value');
writeSync(1, 'ready\n');
process.kill(process.pid, 'SIGKILL');
