import type { ManifestBenchmark } from '../src/manifest.ts';
import { mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

// Collect mode: the suites register their benchmarks without loading Vitest or rocksdb-js.
process.env.ROCKSDB_JS_BENCH_COLLECT = '1';

const root = fileURLToPath(new URL('..', import.meta.url));
const dist = join(root, 'dist');
const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
const load = (path: string) => import(pathToFileURL(join(dist, path)).href);
const { registeredBenchmarks } = await load('src/harness/registry.mjs');
const { FEATURES, MINIMUM_VERSION, unknownFeatures } = await load('src/features.mjs');
const { resultDocumentSchema } = await load('src/result.mjs');

const { filesHash, moduleClosure, workloadHash } = await load('src/workload.mjs');
const { measurementVersions } = await load('src/versions.mjs');
const { vitest, tinybench } = measurementVersions(join(root, 'package.json'));
// Every measurement also runs through the runner (Vitest options) and the worker entry, which are
// started by path rather than imported, so the closure walk cannot reach them from a suite.
const ENTRY_POINTS = [
	join(dist, 'src', 'runner.mjs'),
	join(dist, 'src', 'harness', 'worker-entry.mjs'),
];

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
	const files = filesHash(dist, moduleClosure([join(suitesDir, file), ...ENTRY_POINTS]));
	for (const { id, kind, mode, requires, definition } of added) {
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
			skippable: typeof definition.skipIf === 'function',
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
