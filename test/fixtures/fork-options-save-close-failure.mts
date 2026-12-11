import {
	type CompressionAlgorithm,
	RocksDatabase,
	registryStatus,
	shutdown,
	supportedCompression,
} from '../../src/index.ts';
import { chmodSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';

const path = process.argv[2];
const db = RocksDatabase.open(path);
// A codec other than the base, where the build has one, so a fallback to the base is caught.
const compression = (supportedCompression.find(
	(algorithm) => algorithm !== db.compression.algorithm
) ?? db.compression.algorithm) as CompressionAlgorithm;
const batch = { name: 't/', compression, createColumnFamilies: ['t/a'] };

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
const newest = Math.max(
	...readdirSync(path)
		.filter((file) => /^OPTIONS-\d+$/.test(file))
		.map((file) => Number(file.slice('OPTIONS-'.length)))
);
const saved = readFileSync(join(path, `OPTIONS-${String(newest).padStart(6, '0')}`), 'utf8');
if (!saved.includes('[CFOptions "t/a"]'))
	throw new Error('The shutdown retry did not save an OPTIONS file listing t/a');
const reopened = RocksDatabase.open(path, { name: 't/a' });
const algorithm = reopened.compression.algorithm;
reopened.close();
if (algorithm !== compression)
	throw new Error(
		`The shutdown retry did not save the OPTIONS file: t/a reopened with ${algorithm}`
	);
