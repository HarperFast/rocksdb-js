import { spawnSync } from 'node:child_process';
import { existsSync, readdirSync, statSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const providerDir = join(root, 'test', 'fixtures', 'record-filter-provider');
const providerBinaries = ['record_filter_provider', 'record_filter_unloadable_provider'].map(
	(name) => join(providerDir, 'build', 'Release', `${name}.node`)
);

function providerIsCurrent(): boolean {
	if (!providerBinaries.every((binary) => existsSync(binary))) {
		return false;
	}
	const built = Math.min(...providerBinaries.map((binary) => statSync(binary).mtimeMs));
	const sources = [
		join(root, 'include', 'rocksdb_js_record_filter.h'),
		...readdirSync(providerDir)
			.filter((name) => /\.(c|cc|h|gyp)$/.test(name))
			.map((name) => join(providerDir, name)),
	];
	return sources.every((source) => statSync(source).mtimeMs <= built);
}

/**
 * Builds the record filter provider addons the compaction filter tests load. They are separate
 * addons on purpose (see their binding.gyp), so they are not part of `pnpm build`.
 */
export default function setup(): void {
	if (providerIsCurrent()) {
		return;
	}
	// node-gyp needs Node itself, whichever runtime is running the tests.
	const node =
		process.env.NODE_BINARY ??
		(process.versions.bun || process.versions.deno
			? (process.env.npm_node_execpath ?? 'node')
			: process.execPath);
	const result = spawnSync(
		node,
		[
			join(root, 'node_modules', 'node-gyp', 'bin', 'node-gyp.js'),
			'rebuild',
			`--directory=${providerDir}`,
		],
		{ cwd: root, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], timeout: 10 * 60_000 }
	);
	if (result.status !== 0 || !providerBinaries.every((binary) => existsSync(binary))) {
		throw new Error(
			`Could not build the record filter provider test addon (exit ${result.status}):\n${result.stdout}\n${result.stderr}`,
			{ cause: result.error }
		);
	}
}
