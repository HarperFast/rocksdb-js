import resultSchema from '../shared/result.v1.json' with { type: 'json' };
import {
	type BenchmarkMode,
	completenessProblems,
	computeProfileHash,
	featuresFor,
	type ProfileFields,
	type RuleManifest,
	STABLE_VERSION,
	type SubmittedResult,
} from '../shared/rules.ts';
import { ApiError } from './errors.ts';
import { SUITE_PACKAGE } from './npm.ts';
import ajvFormats from 'ajv-formats';
import { Ajv2020, type ErrorObject } from 'ajv/dist/2020.js';
import semver from 'semver';

export interface Statistics {
	aad: number;
	critical: number;
	df: number;
	mad: number;
	max: number;
	mean: number;
	min: number;
	moe: number;
	p50: number;
	p75: number;
	p99: number;
	p995: number;
	p999: number;
	rme: number;
	samplesCount: number;
	sd: number;
	sem: number;
	variance: number;
}

export type ResultEntry =
	| { id: string; workloadHash: string; status: 'ok'; latency: Statistics; throughput: Statistics }
	| { id: string; workloadHash: string; status: 'skipped'; reason: string };

/** A submission that passed `result.v1.json`. */
export interface ResultDocument {
	schemaVersion: 1;
	rocksdbJs: {
		version: string;
		integrity: string;
		prebuild: { name: string; version: string; integrity: string };
		dependencies: Record<string, { version: string; integrity: string }>;
		rocksdb: string;
		features: string[];
	};
	suite: { package: string; version: string; mode: BenchmarkMode };
	runtime: { name: 'node' | 'bun'; version: string };
	machine: ProfileFields & {
		profileHash: string;
		machineId: string;
		osRelease: string;
		power: { onAC: boolean | null; lowPowerMode: boolean | null };
	};
	results: ResultEntry[];
	startedAt: string;
	durationMs: number;
}

const ajv = new Ajv2020({ allErrors: false, strict: true });
// A CommonJS module: its default export is `module.exports`, which carries the plugin as `default`.
ajvFormats.default(ajv, ['uuid', 'date-time']);

const validateResult = ajv.compile<ResultDocument>(resultSchema);

const stableVersion = { type: 'string', pattern: STABLE_VERSION.source };
const validateManifestShape = ajv.compile<RuleManifest>({
	type: 'object',
	required: ['schemaVersion', 'package', 'version', 'minimumVersion', 'features', 'benchmarks'],
	properties: {
		schemaVersion: { const: 1 },
		package: { const: SUITE_PACKAGE },
		version: stableVersion,
		minimumVersion: stableVersion,
		features: {
			type: 'object',
			maxProperties: 256,
			additionalProperties: { type: 'string', maxLength: 256 },
		},
		benchmarks: {
			type: 'array',
			maxItems: 2000,
			items: {
				type: 'object',
				required: ['id', 'mode', 'requires', 'skippable', 'workloadHash'],
				properties: {
					id: { type: 'string', maxLength: 512 },
					mode: { enum: ['essential', 'full'] },
					requires: { type: 'array', maxItems: 64, items: { type: 'string', maxLength: 64 } },
					skippable: { type: 'boolean' },
					workloadHash: { type: 'string', pattern: '^[0-9a-f]{64}$' },
				},
			},
		},
	},
});

function describe(errors: ErrorObject[] | null | undefined): string {
	const error = errors?.[0];
	return error ? `${error.instancePath || '/'} ${error.message ?? 'is invalid'}` : 'is invalid';
}

/** A 400 naming the first schema violation. Only schema version 1 exists. */
export function validateDocument(value: unknown): ResultDocument {
	if (!validateResult(value)) {
		throw new ApiError(
			400,
			'invalid-document',
			`Result document ${describe(validateResult.errors)}`
		);
	}
	return value;
}

/**
 * A 422 when the manifest is not usable. The manifest is cached for good once it passes, so every
 * version it names must be one `semver` accepts (`STABLE_VERSION` alone admits leading zeros and
 * oversized numbers), or each later submit against it would throw in `semver.lt`.
 */
export function validateManifest(value: unknown, version: string): RuleManifest {
	if (!validateManifestShape(value)) {
		throw new ApiError(
			422,
			'suite-invalid',
			`${SUITE_PACKAGE}@${version} manifest ${describe(validateManifestShape.errors)}`
		);
	}
	const manifest = value as RuleManifest & { version: string };
	const invalidRange = Object.entries(manifest.features).find(
		([, range]) => semver.validRange(range) === null
	);
	const ids = new Set(manifest.benchmarks.map((benchmark) => benchmark.id));
	if (
		manifest.version !== version ||
		semver.valid(manifest.version) === null ||
		semver.valid(manifest.minimumVersion) === null ||
		invalidRange ||
		ids.size !== manifest.benchmarks.length
	) {
		throw new ApiError(
			422,
			'suite-invalid',
			`${SUITE_PACKAGE}@${version} has an inconsistent manifest`
		);
	}
	return manifest;
}

function statisticsProblem(id: string, name: string, statistics: Statistics): string | undefined {
	for (const [key, value] of Object.entries(statistics)) {
		if (!Number.isFinite(value) || value < 0) {
			return `${id}: ${name}.${key} must be finite and non-negative`;
		}
	}
	if (!Number.isInteger(statistics.samplesCount) || statistics.samplesCount < 1) {
		return `${id}: ${name}.samplesCount must be a positive integer`;
	}
	if (statistics.min > statistics.max) {
		return `${id}: ${name}.min exceeds ${name}.max`;
	}
	return undefined;
}

/**
 * `STABLE_VERSION` admits leading zeros and oversized numbers, which npm never publishes; refusing
 * them here keeps such a document from spending the submit quota on a registry lookup.
 */
function nonCanonicalVersion(document: ResultDocument): string | undefined {
	const versions = {
		'rocksdbJs.version': document.rocksdbJs.version,
		'rocksdbJs.prebuild.version': document.rocksdbJs.prebuild.version,
		'suite.version': document.suite.version,
	};
	return Object.entries(versions).find(([, version]) => semver.valid(version) !== version)?.[0];
}

export function checkDocument(document: ResultDocument): void {
	const field = nonCanonicalVersion(document);
	if (field) {
		throw new ApiError(
			400,
			'invalid-document',
			`Result document /${field.replaceAll('.', '/')} is not a valid version`
		);
	}
	for (const result of document.results) {
		if (result.status !== 'ok') {
			continue;
		}
		const problem =
			statisticsProblem(result.id, 'latency', result.latency) ??
			statisticsProblem(result.id, 'throughput', result.throughput);
		if (problem) {
			throw new ApiError(422, 'statistic-out-of-bounds', problem);
		}
	}
	if (document.machine.profileHash !== computeProfileHash(document.machine)) {
		throw new ApiError(
			422,
			'profile-hash-mismatch',
			'machine.profileHash is not the hash of the machine fields'
		);
	}
}

function sameSet(left: readonly string[], right: readonly string[]): boolean {
	const set = new Set(left);
	return (
		set.size === left.length && left.length === right.length && right.every((item) => set.has(item))
	);
}

export function checkAgainstManifest(document: ResultDocument, manifest: RuleManifest): void {
	const { version } = document.rocksdbJs;
	if (semver.lt(version, manifest.minimumVersion)) {
		throw new ApiError(
			422,
			'release-unsupported',
			`Suite ${document.suite.version} supports rocksdb-js ${manifest.minimumVersion} and later`
		);
	}
	if (!sameSet(document.rocksdbJs.features, featuresFor(manifest.features, version))) {
		throw new ApiError(
			422,
			'features-mismatch',
			`rocksdbJs.features is not the feature set of ${version} in suite ${document.suite.version}`
		);
	}
	const problems = completenessProblems(
		manifest,
		document.suite.mode,
		version,
		document.results as SubmittedResult[]
	);
	if (problems.length > 0) {
		const shown = problems.slice(0, 5).join('; ');
		const more = problems.length > 5 ? ` (and ${problems.length - 5} more)` : '';
		throw new ApiError(422, 'incomplete-run', `Not a complete run: ${shown}${more}`);
	}
}
