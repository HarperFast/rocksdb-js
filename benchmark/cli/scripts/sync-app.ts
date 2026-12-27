/**
 * Copies what the results site shares with the CLI into `benchmark/app/shared/`: the API contract,
 * the rules both sides enforce, and the result JSON Schema. `--check` fails when the copy differs,
 * so a change to any of them lands in the same PR as the server's.
 */
import { resultDocumentSchema } from '../src/result.ts';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const cliRoot = fileURLToPath(new URL('..', import.meta.url));
const repoRoot = join(cliRoot, '..', '..');
const sharedDir = join(repoRoot, 'benchmark', 'app', 'shared');
const SOURCES = ['contract.ts', 'rules.ts'];
const SCHEMA = 'result.v1.json';

const check = process.argv.includes('--check');
const stale: string[] = [];

for (const name of SOURCES) {
	const source = readFileSync(join(cliRoot, 'src', name), 'utf8');
	const target = join(sharedDir, name);
	if (check) {
		if (!existsSync(target) || readFileSync(target, 'utf8') !== source) {
			stale.push(name);
		}
	} else {
		mkdirSync(sharedDir, { recursive: true });
		writeFileSync(target, source);
	}
}

// Compared parsed, because the formatter owns the file's layout.
const schemaTarget = join(sharedDir, SCHEMA);
if (check) {
	if (
		!existsSync(schemaTarget) ||
		!isDeepStrictEqual(JSON.parse(readFileSync(schemaTarget, 'utf8')), resultDocumentSchema)
	) {
		stale.push(SCHEMA);
	}
} else {
	writeFileSync(schemaTarget, `${JSON.stringify(resultDocumentSchema, null, 2)}\n`);
	// pnpm is a .cmd launcher on Windows, which needs a shell; a relative path needs no quoting.
	const formatted = spawnSync('pnpm', ['exec', 'oxfmt', `benchmark/app/shared/${SCHEMA}`], {
		cwd: repoRoot,
		stdio: 'inherit',
		shell: process.platform === 'win32',
	});
	if (formatted.status !== 0) {
		throw new Error(`oxfmt failed on ${schemaTarget}`);
	}
}

if (stale.length > 0) {
	console.error(
		`benchmark/app/shared is out of date (${stale.join(', ')}); run \`pnpm sync:bench-app\``
	);
	process.exit(1);
}
