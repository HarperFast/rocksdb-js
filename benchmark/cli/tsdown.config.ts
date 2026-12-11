import { defineConfig, type UserConfig } from 'tsdown';

const config: UserConfig = defineConfig({
	// Unbundled so the output mirrors the source: a suite's workload hash covers exactly the modules
	// it imports (see scripts/generate-manifest.ts), and Node loads the CLI without type stripping,
	// which it refuses under node_modules.
	dts: false,
	entry: ['src/**/*.ts', 'suites/**/*.bench.ts'],
	format: ['es'],
	hash: false,
	outDir: 'dist',
	platform: 'node',
	root: '.',
	tsconfig: '../../tsconfig.json',
	unbundle: true,
});
export default config;
