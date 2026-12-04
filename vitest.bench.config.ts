import { readFileSync } from 'node:fs';
import os from 'node:os';
import { resolve } from 'node:path';
import { defineConfig } from 'vitest/config';

// `pnpm bench` measures the repo's own build: the published-release path is the
// @harperfast/rocksdb-js-bench CLI in benchmark/cli.
process.env.ROCKSDB_JS_BENCH_TARGET ??= resolve('dist/index.mjs');

const runtime = process.versions.bun
	? `Bun/${process.versions.bun}`
	: process.versions.deno
		? `Deno/${process.versions.deno}`
		: `Node.js/${process.versions.node}`;
const memory = `${(os.totalmem() / 1024 / 1024 / 1024).toFixed(0)}GB`;
const version = JSON.parse(readFileSync('./package.json', 'utf8')).version;
console.log(
	`${runtime} (${process.platform}/${process.arch}, ${os.cpus().length} cpus, ${memory}) rocksdb-js/${version}`
);

export default defineConfig({
	test: {
		benchmark: {
			include: ['benchmark/cli/suites/**/*.bench.ts', 'benchmark/local/**/*.bench.ts'],
		},
		// Native ESM: Vite's module runner turns every imported binding into a getter, which
		// dominates the cost of a fast benchmark body.
		experimental: { viteModuleRunner: false },
		include: [],
		// The forks pool cannot start under Bun with Vitest 5.
		pool: 'threads',
		reporters: ['verbose'],
		watch: false,
	},
});
