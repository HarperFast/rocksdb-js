import type { ProfileFields } from '../shared/rules.ts';
import { ApiError } from './errors.ts';
import { parseRuntimeMajor } from './query.ts';
import type { RunRecord, RunRecordResult } from './runs.ts';

/**
 * The public dashboard reads. Both answer from one window of the newest visible runs, bounded by
 * rows and by stored result entries, and say so when the window stopped short of history. Rows are
 * folded into per-route accumulators as they stream; no read collects the window's rows.
 */
export const DASHBOARD_ROUTES = {
	profiles: '/api/v1/profiles',
	series: '/api/v1/series',
} as const;

export const MAX_READ_RUNS = 500;
/** A run holds at most 2,000 results (result.v1.json), so a window always takes its first run. */
export const MAX_READ_RESULTS = 100_000;
/** Above the largest single run's points, so a series always takes its first matching run. */
export const MAX_SERIES_BYTES = 4 * 1024 * 1024;

export type WindowRow = Pick<
	RunRecord,
	| 'id'
	| 'profileHash'
	| 'machine'
	| 'rocksdbJsVersion'
	| 'runtimeName'
	| 'runtimeMajor'
	| 'results'
	| 'hidden'
	| 'submittedAt'
>;

export const WINDOW_SELECT: ReadonlyArray<keyof WindowRow> = [
	'id',
	'profileHash',
	'machine',
	'rocksdbJsVersion',
	'runtimeName',
	'runtimeMajor',
	'results',
	'hidden',
	'submittedAt',
];

interface Coverage {
	/** The window or a response budget stopped before the oldest visible run. */
	truncated: boolean;
	/** ISO time of the oldest run included, when `truncated`; otherwise null. */
	coveredFrom: string | null;
}

export interface ProfileSummary {
	profileHash: string;
	machine: ProfileFields | null;
	runs: number;
	lastSubmittedAt: string;
	runtimes: Array<{ name: 'node' | 'bun'; major: number; runs: number }>;
}

export interface ProfilesResponse extends Coverage {
	profiles: ProfileSummary[];
}

export interface SeriesPoint {
	version: string;
	runs: number;
	hz: { median: number; min: number; max: number };
	/** Median of the runs' throughput rme (%). */
	rme: number;
	/** Median of the runs' latency p99 (ms). */
	p99: number;
}

export interface SeriesResponse extends Coverage {
	benchmarks: Array<{
		id: string;
		series: Array<{ workloadHash: string; points: SeriesPoint[] }>;
	}>;
}

export interface SeriesQuery {
	profileHash: string;
	runtime: 'node' | 'bun';
	runtimeMajor: number;
}

interface QueryParameters {
	get(name: string): string | null;
}

function invalid(message: string): ApiError {
	return new ApiError(400, 'invalid-request', message);
}

export function parseSeriesQuery(parameters: QueryParameters): SeriesQuery {
	const profileHash = parameters.get('profileHash') ?? '';
	if (!/^[0-9a-f]{64}$/.test(profileHash)) {
		throw invalid('profileHash must be 64 lowercase hex digits');
	}
	const runtime = parameters.get('runtime');
	if (runtime !== 'node' && runtime !== 'bun') {
		throw invalid('runtime must be node or bun');
	}
	const runtimeMajor = parseRuntimeMajor(parameters.get('runtimeMajor') ?? '');
	return { profileHash, runtime, runtimeMajor };
}

interface WindowScan {
	truncated: boolean;
	/** The oldest row `take` accepted; every visible run from it to the newest was offered. */
	oldest: Pick<WindowRow, 'submittedAt'> | undefined;
}

/**
 * Offers `take` each visible row of `rows` (newest first, plus a lookahead row past the row budget)
 * until a window budget is reached or `take` refuses a row. The store yields only `1:` keys, so a row
 * whose `hidden` disagrees is stale and skipped rather than trusted.
 */
export async function scanWindow(
	rows: AsyncIterable<WindowRow>,
	take: (row: WindowRow) => boolean
): Promise<WindowScan> {
	let seen = 0;
	let runs = 0;
	let results = 0;
	let oldest: WindowScan['oldest'];
	for await (const row of rows) {
		seen++;
		// Charged before the visibility check: a skipped row was decoded all the same.
		const entries = Array.isArray(row.results) ? row.results.length : 0;
		if (results + entries > MAX_READ_RESULTS) {
			return { truncated: true, oldest };
		}
		results += entries;
		if (row.hidden !== false) {
			continue;
		}
		if (runs === MAX_READ_RUNS || !take(row)) {
			return { truncated: true, oldest };
		}
		runs++;
		oldest = { submittedAt: row.submittedAt };
	}
	return { truncated: seen > MAX_READ_RUNS, oldest };
}

function coverage({ truncated, oldest }: WindowScan): Coverage {
	return {
		truncated,
		coveredFrom: truncated && oldest ? new Date(oldest.submittedAt).toISOString() : null,
	};
}

function machineOf(row: WindowRow): ProfileFields | null {
	const machine = row.machine;
	if (!machine?.storage) {
		return null;
	}
	return {
		os: machine.os,
		arch: machine.arch,
		libc: machine.libc,
		cpuModel: machine.cpuModel,
		cpuCores: machine.cpuCores,
		memoryBytes: machine.memoryBytes,
		storage: { fsType: machine.storage.fsType, device: machine.storage.device },
	};
}

export async function readProfiles(rows: AsyncIterable<WindowRow>): Promise<ProfilesResponse> {
	const profiles = new Map<string, ProfileSummary & { runtimeRuns: Map<string, number> }>();
	const scan = await scanWindow(rows, (row) => {
		let profile = profiles.get(row.profileHash);
		if (!profile) {
			profile = {
				profileHash: row.profileHash,
				machine: null,
				runs: 0,
				lastSubmittedAt: new Date(row.submittedAt).toISOString(),
				runtimes: [],
				runtimeRuns: new Map(),
			};
			profiles.set(row.profileHash, profile);
		}
		profile.runs++;
		profile.machine ??= machineOf(row);
		if (typeof row.runtimeMajor === 'number') {
			const key = `${row.runtimeName}:${row.runtimeMajor}`;
			profile.runtimeRuns.set(key, (profile.runtimeRuns.get(key) ?? 0) + 1);
		}
		return true;
	});
	const list = [...profiles.values()].map(({ runtimeRuns, ...profile }) => ({
		...profile,
		runtimes: [...runtimeRuns]
			.map(([key, runs]) => {
				const [name, major] = key.split(':');
				return { name: name as 'node' | 'bun', major: Number(major), runs };
			})
			.sort((a, b) => byCodeUnit(a.name, b.name) || b.major - a.major),
	}));
	list.sort(
		(a, b) =>
			byCodeUnit(b.lastSubmittedAt, a.lastSubmittedAt) || byCodeUnit(a.profileHash, b.profileHash)
	);
	return { profiles: list, ...coverage(scan) };
}

interface VersionKey {
	version: string;
	release: number[] | undefined;
}

function versionKey(version: string): VersionKey {
	const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(version);
	return { version, release: match?.slice(1).map(Number) };
}

function compareKeys(
	{ version: a, release: left }: VersionKey,
	{ version: b, release: right }: VersionKey
): number {
	if (left && right) {
		return left[0] - right[0] || left[1] - right[1] || left[2] - right[2];
	}
	if (left || right) {
		return left ? -1 : 1;
	}
	return byCodeUnit(a, b);
}

/** Stable versions in release order, then anything else in code-unit order; total and non-throwing. */
export function compareVersions(a: string, b: string): number {
	return compareKeys(versionKey(a), versionKey(b));
}

/** Each version's position in `compareVersions` order, so that sorting by it parses nothing again. */
function rankVersions(versions: Iterable<string>): Map<string, number> {
	const ordered = Array.from(versions, versionKey).sort(compareKeys);
	return new Map(ordered.map(({ version }, rank) => [version, rank]));
}

export function median(values: readonly number[]): number {
	return sortedMedian([...values].sort(ascending));
}

function ascending(a: number, b: number): number {
	return a - b;
}

function sortedMedian(sorted: readonly number[]): number {
	const middle = sorted.length >> 1;
	if (sorted.length % 2 === 1) {
		return sorted[middle];
	}
	const low = sorted[middle - 1];
	const high = sorted[middle];
	const sum = low + high;
	return Number.isFinite(sum) ? sum / 2 : low / 2 + high / 2;
}

type OkResult = Extract<RunRecordResult, { status: 'ok' }>;

function measured(row: WindowRow): OkResult[] {
	const results = Array.isArray(row.results) ? row.results : [];
	return results.filter((result): result is OkResult => result.status === 'ok' && !!result.stats);
}

const WORST_NUMBER = -Number.MAX_VALUE;

function jsonBytes(value: unknown): number {
	return Buffer.byteLength(JSON.stringify(value)) + 1;
}

function pointBytes(version: string): number {
	return jsonBytes({
		version,
		runs: MAX_READ_RUNS,
		hz: { median: WORST_NUMBER, min: WORST_NUMBER, max: WORST_NUMBER },
		rme: WORST_NUMBER,
		p99: WORST_NUMBER,
	} satisfies SeriesPoint);
}

interface Samples {
	/** The index of the first (newest) row that measured this point; lower is more recent. */
	newestRow: number;
	hz: number[];
	rme: number[];
	p99: number[];
}

type Aggregate = Map<string, Map<string, Map<string, Samples>>>;

/** The bytes `results` of `version` would add to the response, counting each new entry at its largest. */
function addedBytes(
	aggregate: Aggregate,
	results: OkResult[],
	version: string,
	point: number
): number {
	let added = 0;
	for (const { id, workloadHash } of results) {
		const series = aggregate.get(id);
		const points = series?.get(workloadHash);
		if (!series) {
			added += jsonBytes({ id, series: [] });
		}
		if (!points) {
			added += jsonBytes({ workloadHash, points: [] });
		}
		if (!points?.has(version)) {
			added += point;
		}
	}
	return added;
}

function addSamples(
	aggregate: Aggregate,
	results: OkResult[],
	version: string,
	rowIndex: number
): void {
	for (const { id, workloadHash, stats } of results) {
		let series = aggregate.get(id);
		if (!series) {
			series = new Map();
			aggregate.set(id, series);
		}
		let points = series.get(workloadHash);
		if (!points) {
			points = new Map();
			series.set(workloadHash, points);
		}
		let samples = points.get(version);
		if (!samples) {
			samples = { newestRow: rowIndex, hz: [], rme: [], p99: [] };
			points.set(version, samples);
		}
		samples.hz.push(stats.hz);
		samples.rme.push(stats.rme);
		samples.p99.push(stats.p99);
	}
}

/** Sorts the samples' own arrays, which nothing reads afterwards. */
function toPoint(version: string, samples: Samples): SeriesPoint {
	const hz = samples.hz.sort(ascending);
	return {
		version,
		runs: hz.length,
		hz: { median: sortedMedian(hz), min: hz[0], max: hz.at(-1)! },
		rme: sortedMedian(samples.rme.sort(ascending)),
		p99: sortedMedian(samples.p99.sort(ascending)),
	};
}

function byCodeUnit(a: string, b: string): number {
	return a < b ? -1 : a > b ? 1 : 0;
}

/**
 * Per benchmark, per workload hash, per release: the matching runs' aggregate. Runs are taken whole,
 * newest first, until the next would push the response past `MAX_SERIES_BYTES`; `coveredFrom` is
 * then the oldest run offered before it, since every matching run from there on is included.
 */
export async function readSeries(
	rows: AsyncIterable<WindowRow>,
	query: SeriesQuery
): Promise<SeriesResponse> {
	const aggregate: Aggregate = new Map();
	const versions = new Set<string>();
	const pointSizes = new Map<string, number>();
	let rowIndex = 0;
	let bytes = jsonBytes({
		benchmarks: [],
		truncated: true,
		coveredFrom: new Date(0).toISOString(),
	});
	const scan = await scanWindow(rows, (row) => {
		if (
			row.profileHash !== query.profileHash ||
			row.runtimeName !== query.runtime ||
			row.runtimeMajor !== query.runtimeMajor
		) {
			return true;
		}
		const results = measured(row);
		let point = pointSizes.get(row.rocksdbJsVersion);
		if (point === undefined) {
			point = pointBytes(row.rocksdbJsVersion);
			pointSizes.set(row.rocksdbJsVersion, point);
		}
		const added = addedBytes(aggregate, results, row.rocksdbJsVersion, point);
		if (bytes + added > MAX_SERIES_BYTES) {
			return false;
		}
		bytes += added;
		versions.add(row.rocksdbJsVersion);
		addSamples(aggregate, results, row.rocksdbJsVersion, rowIndex++);
		return true;
	});
	const ranks = rankVersions(versions);
	const benchmarks = [...aggregate]
		.sort(([a], [b]) => byCodeUnit(a, b))
		.map(([id, series]) => ({
			id,
			series: [...series]
				.map(([workloadHash, points]) => {
					const sorted = [...points].sort(([a], [b]) => ranks.get(a)! - ranks.get(b)!);
					return { workloadHash, sorted };
				})
				// By newest release measured; on a shared one, the most recently run there first.
				.sort(
					(a, b) =>
						ranks.get(b.sorted.at(-1)![0])! - ranks.get(a.sorted.at(-1)![0])! ||
						a.sorted.at(-1)![1].newestRow - b.sorted.at(-1)![1].newestRow
				)
				.map(({ workloadHash, sorted }) => ({
					workloadHash,
					points: sorted.map(([version, samples]) => toPoint(version, samples)),
				})),
		}));
	return { benchmarks, ...coverage(scan) };
}
