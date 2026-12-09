import { RocksDatabase, registryStatus, shutdown } from '../../src/index.ts';
import { chmodSync } from 'node:fs';

const path = process.argv[2];
const batch = { name: 't/', compression: 'none' as const, createColumnFamilies: ['t/a'] };
const db = RocksDatabase.open(path);

chmodSync(path, 0o555);
try {
	try {
		RocksDatabase.open(path, batch).close();
		throw new Error('Expected the create to fail on a read-only directory');
	} catch (error) {
		if (!String(error).includes('IO error')) throw error;
	}
	try {
		db.close();
		throw new Error('Expected close to fail while the OPTIONS file cannot be saved');
	} catch (error) {
		if (!String(error).includes('Failed to save the OPTIONS file during close')) throw error;
	}
} finally {
	chmodSync(path, 0o755);
}
if (!registryStatus().some((entry) => entry.path === path && entry.closeError))
	throw new Error('The failed OPTIONS save did not quarantine the descriptor');

shutdown();
const reopened = RocksDatabase.open(path, { name: 't/a' });
const algorithm = reopened.compression.algorithm;
reopened.close();
if (algorithm !== 'none')
	throw new Error(
		`The shutdown retry did not save the OPTIONS file: t/a reopened with ${algorithm}`
	);
