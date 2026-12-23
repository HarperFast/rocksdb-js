import type { RunSummary } from '../shared/contract.ts';
import { type BenchmarkMode, type ProfileFields, runtimeMajor } from '../shared/rules.ts';
import type { ResultDocument } from './documents.ts';

/** The read numbers of one ok result: throughput mean (ops/s), its rme (%), and latency p99 (ms). */
export interface ResultStats {
	hz: number;
	rme: number;
	p99: number;
}

export type RunRecordResult =
	| { id: string; workloadHash: string; status: 'ok'; stats: ResultStats }
	| { id: string; workloadHash: string; status: 'skipped'; reason: string };

export interface RunRecord {
	id: string;
	githubId: number;
	login: string;
	profileHash: string;
	machineId: string;
	/** The fields the profile hash covers, so any run of a profile describes it. */
	machine: ProfileFields;
	rocksdbJsVersion: string;
	runtimeName: 'node' | 'bun';
	runtimeVersion: string;
	/** Undefined only for a version without a leading major, which result.v1.json refuses. */
	runtimeMajor: number | undefined;
	suiteVersion: string;
	suiteMode: BenchmarkMode;
	results: RunRecordResult[];
	hidden: boolean;
	submittedAt: number;
	visibleOrder: string;
	statusOrder: string;
	statusMajorOrder: string;
}

/**
 * The dashboard's index key. Visible runs carry the `1:` prefix, so a descending range over it reads
 * visible runs newest first and never spends its budget on hidden ones; Harper would otherwise
 * post-sort a filtered search before applying its limit.
 */
export function visibleOrder(hidden: boolean, submittedAt: number, id: string): string {
	return `${hidden ? 0 : 1}:${String(submittedAt).padStart(15, '0')}:${id}`;
}

/**
 * The prefix every run of one account, release, runtime and visibility shares in `statusOrder`, or,
 * given a runtime major, in `statusMajorOrder`.
 */
export function statusPrefix(
	githubId: number,
	version: string,
	runtime: string,
	major: number | undefined,
	hidden: boolean = false
): string {
	const majorPart = major === undefined ? '' : `${major}:`;
	return `${githubId}:${version}:${runtime}:${majorPart}${hidden ? 0 : 1}:`;
}

type StatusKeyFields = Pick<
	RunRecord,
	'githubId' | 'rocksdbJsVersion' | 'runtimeName' | 'runtimeMajor' | 'submittedAt' | 'id'
>;

/**
 * The status index keys: like `visibleOrder`, but grouped by account, release, runtime and (in
 * `statusMajorOrder`) runtime major first, so a status lookup is one reverse range over that group's
 * visible runs that stops at its limit.
 */
export function statusKeys(
	run: StatusKeyFields,
	hidden: boolean
): Pick<RunRecord, 'statusOrder' | 'statusMajorOrder'> {
	const suffix = `${String(run.submittedAt).padStart(15, '0')}:${run.id}`;
	const prefix = (major: number | undefined) =>
		statusPrefix(run.githubId, run.rocksdbJsVersion, run.runtimeName, major, hidden);
	return {
		statusOrder: `${prefix(undefined)}${suffix}`,
		statusMajorOrder: `${prefix(run.runtimeMajor)}${suffix}`,
	};
}

export function runRecord(
	id: string,
	githubId: number,
	login: string,
	document: ResultDocument,
	submittedAt: number
): RunRecord {
	const { machine } = document;
	const record: Omit<RunRecord, 'statusOrder' | 'statusMajorOrder'> = {
		id,
		githubId,
		login,
		profileHash: machine.profileHash,
		machineId: machine.machineId,
		machine: {
			os: machine.os,
			arch: machine.arch,
			libc: machine.libc,
			cpuModel: machine.cpuModel.trim(),
			cpuCores: machine.cpuCores,
			memoryBytes: machine.memoryBytes,
			storage: { fsType: machine.storage.fsType, device: machine.storage.device },
		},
		rocksdbJsVersion: document.rocksdbJs.version,
		runtimeName: document.runtime.name,
		runtimeVersion: document.runtime.version,
		runtimeMajor: runtimeMajor(document.runtime.version),
		suiteVersion: document.suite.version,
		suiteMode: document.suite.mode,
		results: document.results.map((result) =>
			result.status === 'ok'
				? {
						id: result.id,
						workloadHash: result.workloadHash,
						status: 'ok',
						stats: {
							hz: result.throughput.mean,
							rme: result.throughput.rme,
							p99: result.latency.p99,
						},
					}
				: {
						id: result.id,
						workloadHash: result.workloadHash,
						status: 'skipped',
						reason: result.reason,
					}
		),
		hidden: false,
		submittedAt,
		visibleOrder: visibleOrder(false, submittedAt, id),
	};
	return { ...record, ...statusKeys(record, false) };
}

export function runSummary(record: RunRecord): RunSummary {
	return {
		runId: record.id,
		login: record.login,
		profileHash: record.profileHash,
		rocksdbJsVersion: record.rocksdbJsVersion,
		runtime: { name: record.runtimeName, version: record.runtimeVersion },
		suite: { version: record.suiteVersion, mode: record.suiteMode },
		results: record.results.map((result) =>
			result.status === 'ok'
				? { id: result.id, workloadHash: result.workloadHash, status: 'ok' }
				: {
						id: result.id,
						workloadHash: result.workloadHash,
						status: 'skipped',
						reason: result.reason,
					}
		),
		submittedAt: new Date(record.submittedAt).toISOString(),
	};
}
