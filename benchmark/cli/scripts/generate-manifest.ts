import type { ManifestBenchmark } from '../src/manifest.ts';
import { mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

// Collect mode: the suites register their benchmarks without loading Vitest or rocksdb-js.
process.env.ROCKSDB_JS_BENCH_COLLECT = '1';

const root = fileURLToPath(new URL('..', import.meta.url));
const dist = join(root, 'dist');
const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
const vitestPackage = createRequire(join(root, 'package.json')).resolve('vitest/package.json');
const vitest = JSON.parse(readFileSync(vitestPackage, 'utf8')).version;
const tinybench = packageVersion(createRequire(vitestPackage).resolve('tinybench'), 'tinybench');

/** tinybench does not export its package.json, so find it above the resolved entry point. */
function packageVersion(entry: string, name: string): string {
	for (let dir = dirname(entry); dir !== dirname(dir); dir = dirname(dir)) {
		try {
			const candidate = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8'));
			if (candidate.name === name) {
				return candidate.version;
			}
		} catch {
			// Not a package root; keep walking up.
		}
	}
	throw new Error(`Cannot find the version of ${name}`);
}

const load = (path: string) => import(pathToFileURL(join(dist, path)).href);
const { registeredBenchmarks } = await load('src/harness/registry.mjs');
const { FEATURES, MINIMUM_VERSION, unknownFeatures } = await load('src/features.mjs');
const { resultDocumentSchema } = await load('src/result.mjs');

const { filesHash, moduleClosure, workloadHash } = await load('src/workload.mjs');
// Loaded by URL rather than imported, so the closure walk cannot see it.
const WORKER_ENTRY = join(dist, 'src', 'harness', 'worker-entry.mjs');

const benchmarks: ManifestBenchmark[] = [];
const suitesDir = join(dist, 'suites');
for (const file of readdirSync(suitesDir)
	.filter((name) => name.endsWith('.bench.mjs'))
	.sort()) {
	const before = new Set(registeredBenchmarks().map((entry: { id: string }) => entry.id));
	await import(pathToFileURL(join(suitesDir, file)).href);
	const added = registeredBenchmarks().filter((entry: { id: string }) => !before.has(entry.id));
	if (added.length === 0) {
		throw new Error(`${file} registered no benchmarks`);
	}
	const files = filesHash(dist, moduleClosure([join(suitesDir, file), WORKER_ENTRY]));
	for (const { id, kind, mode, requires } of added) {
		const unknown = unknownFeatures(requires);
		if (unknown.length > 0) {
			throw new Error(`${id} requires unknown feature(s): ${unknown.join(', ')}`);
		}
		benchmarks.push({
			id,
			file,
			mode,
			kind,
			requires,
			workloadHash: workloadHash({ id, mode, filesHash: files, vitest, tinybench }),
		});
	}
}

const manifest = {
	schemaVersion: 1,
	package: pkg.name,
	version: pkg.version,
	minimumVersion: MINIMUM_VERSION,
	features: FEATURES,
	vitest,
	tinybench,
	benchmarks,
};
writeFileSync(join(dist, 'manifest.json'), `${JSON.stringify(manifest, null, '\t')}\n`);
mkdirSync(join(dist, 'schema'), { recursive: true });
writeFileSync(
	join(dist, 'schema', 'result.v1.json'),
	`${JSON.stringify(resultDocumentSchema, null, '\t')}\n`
);
console.log(`manifest: ${benchmarks.length} benchmarks from ${pkg.name}@${pkg.version}`);
