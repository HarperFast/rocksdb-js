import type { BenchmarkMode } from './harness/registry.ts';
import { readFileSync } from 'node:fs';

export interface ManifestBenchmark {
	id: string;
	file: string;
	mode: BenchmarkMode;
	kind: 'single' | 'worker';
	requires: string[];
	/** Declares a `skipIf`: the only benchmarks a run may skip for a reason other than a missing feature. */
	skippable: boolean;
	/**
	 * SHA-256 over the benchmark id and mode, the built suite file plus every module it imports
	 * (harness and data generators included), and the exact Vitest and Tinybench versions. Equal
	 * hashes mean the same measured workload.
	 */
	workloadHash: string;
}

/** `dist/manifest.json`, generated at build time and published with the CLI. */
export interface Manifest {
	schemaVersion: 1;
	package: string;
	version: string;
	minimumVersion: string;
	features: Record<string, string>;
	vitest: string;
	tinybench: string;
	benchmarks: ManifestBenchmark[];
}

export function loadManifest(url: URL = new URL('../manifest.json', import.meta.url)): Manifest {
	return JSON.parse(readFileSync(url, 'utf8'));
}

/** The benchmarks a run in `mode` executes: `essential` is a subset of `full`. */
export function benchmarksForMode(manifest: Manifest, mode: BenchmarkMode): ManifestBenchmark[] {
	return manifest.benchmarks.filter(
		(benchmark) => mode === 'full' || benchmark.mode === 'essential'
	);
}
