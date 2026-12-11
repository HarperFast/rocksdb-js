// Packs the built CLI, installs it into a clean directory (so its suites run from under
// node_modules, as they do for users), benchmarks two published releases that differ in a
// feature, and checks the result documents. Needs network access and takes several minutes.
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const OLD = '2.14.0';
const NEW = '2.16.0';
const MINUTE = 60_000;

const root = fileURLToPath(new URL('..', import.meta.url));
const work = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-e2e-'));
const consumer = join(work, 'consumer');
const out = join(work, 'out');
// Not under tmpdir(): /tmp is tmpfs on many Linux hosts, which the harness refuses to measure.
const data = mkdtempSync(join(root, '.e2e-data-'));
let failed = false;

function check(condition: unknown, message: string): void {
	if (!condition) {
		failed = true;
		console.error(`FAIL: ${message}`);
	} else {
		console.log(`ok: ${message}`);
	}
}

try {
	const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm';
	const shell = process.platform === 'win32';
	execFileSync('pnpm', ['pack', '--pack-destination', work], {
		cwd: root,
		stdio: 'inherit',
		shell,
		timeout: 5 * MINUTE,
	});
	const tarball = readdirSync(work).find((name) => name.endsWith('.tgz'))!;
	mkdirSync(consumer);
	writeFileSync(join(consumer, 'package.json'), JSON.stringify({ name: 'e2e', private: true }));
	execFileSync(npm, ['install', '--no-audit', '--no-fund', join(work, tarball)], {
		cwd: consumer,
		stdio: 'inherit',
		shell,
		timeout: 10 * MINUTE,
	});

	const cli = join(
		consumer,
		'node_modules',
		'@harperfast',
		'rocksdb-js-bench',
		'dist',
		'src',
		'cli.mjs'
	);
	const manifest = JSON.parse(readFileSync(join(cli, '..', '..', 'manifest.json'), 'utf8'));
	// An unfinished run's install: its owner is unproven, so the run must leave it alone.
	const installs = join(work, 'cache', 'rocksdb-js-bench', 'installs');
	mkdirSync(join(installs, 'run-unfinished'), { recursive: true });
	execFileSync(
		process.execPath,
		[cli, 'run', '--versions', `${OLD} || ${NEW}`, '--mode', 'essential', '--out', out],
		{
			cwd: work,
			stdio: 'inherit',
			// The CLI's own per-release deadline is 120 minutes; two essential runs take minutes.
			timeout: 60 * MINUTE,
			env: {
				...process.env,
				XDG_CACHE_HOME: join(work, 'cache'),
				XDG_CONFIG_HOME: join(work, 'config'),
				ROCKSDB_JS_BENCH_DATA_DIR: data,
			},
		}
	);

	const documents = readdirSync(out).map((name) =>
		JSON.parse(readFileSync(join(out, name), 'utf8'))
	);
	const byVersion = new Map(documents.map((document) => [document.rocksdbJs.version, document]));
	check(byVersion.size === 2, `one result document for each of ${OLD} and ${NEW}`);
	check(
		readdirSync(installs).join() === 'run-unfinished',
		"every release install was removed after its run, and an earlier run's install was kept"
	);
	const getMany = manifest.benchmarks.filter(
		(benchmark: any) => benchmark.mode === 'essential' && benchmark.requires.includes('getMany')
	);
	const worker = manifest.benchmarks.filter(
		(benchmark: any) => benchmark.mode === 'essential' && benchmark.kind === 'worker'
	);
	check(
		getMany.length > 0 && worker.length > 0,
		'the essential suite has getMany and worker benchmarks'
	);
	for (const [version, document] of byVersion) {
		const results = new Map(document.results.map((result: any) => [result.id, result]));
		check(
			document.rocksdbJs.integrity.startsWith('sha512-') &&
				document.rocksdbJs.prebuild.integrity.startsWith('sha512-'),
			`${version}: root and prebuild integrity recorded`
		);
		check(
			document.rocksdbJs.dependencies.msgpackr?.integrity?.startsWith('sha512-'),
			`${version}: resolved dependencies recorded`
		);
		check(
			document.results.every((result: any) => !/lmdb/i.test(result.id)),
			`${version}: no LMDB benchmarks`
		);
		check(
			worker.every((benchmark: any) => (results.get(benchmark.id) as any)?.status === 'ok'),
			`${version}: worker benchmarks ran`
		);
		for (const benchmark of getMany) {
			const result = results.get(benchmark.id) as any;
			const expected =
				version === OLD
					? result?.status === 'skipped' && result.reason === 'feature-missing:getMany'
					: result?.status === 'ok';
			check(
				expected,
				`${version}: ${benchmark.id} is ${version === OLD ? 'feature-missing' : 'ok'}`
			);
		}
	}
} finally {
	rmSync(work, { recursive: true, force: true });
	rmSync(data, { recursive: true, force: true });
}

if (failed) {
	process.exitCode = 1;
}
