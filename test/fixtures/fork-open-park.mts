// Opens the database once and reports how the open ended. With ROCKSDB_JS_OPEN_FILE_OP_PARK and
// ROCKSDB_JS_OPEN_FILE_OP_PARK_FILE set, the open parks before that file operation, where the test
// kills this process or releases it.
import { RocksDatabase } from '../../src/index.ts';
import { writeSync } from 'node:fs';

const [dbPath, options] = process.argv.slice(2);
try {
	RocksDatabase.open(dbPath, JSON.parse(options ?? '{}')).close();
	writeSync(1, 'opened\n');
} catch (error) {
	const { code, message } = error as Error & { code?: string };
	writeSync(1, `failed: ${code ?? ''} ${message}\n`);
}
