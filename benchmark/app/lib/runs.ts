import type { RunSummary } from '../shared/contract.ts';
import { type BenchmarkMode, runtimeMajor } from '../shared/rules.ts';
import type { ResultDocument } from './documents.ts';

export interface RunRecord {
	id: string;
	githubId: number;
	login: string;
	profileHash: string;
	machineId: string;
	rocksdbJsVersion: string;
	runtimeName: 'node' | 'bun';
	runtimeVersion: string;
	/** Undefined only for a version `semver.coerce` cannot read, which result.v1.json refuses. */
	runtimeMajor: number | undefined;
	suiteVersion: string;
	suiteMode: BenchmarkMode;
	results: RunSummary['results'];
	hidden: boolean;
	submittedAt: number;
}

export function runRecord(
	id: string,
	githubId: number,
	login: string,
	document: ResultDocument,
	submittedAt: number
): RunRecord {
	return {
		id,
		githubId,
		login,
		profileHash: document.machine.profileHash,
		machineId: document.machine.machineId,
		rocksdbJsVersion: document.rocksdbJs.version,
		runtimeName: document.runtime.name,
		runtimeVersion: document.runtime.version,
		runtimeMajor: runtimeMajor(document.runtime.version),
		suiteVersion: document.suite.version,
		suiteMode: document.suite.mode,
		results: document.results.map((result) =>
			result.status === 'ok'
				? { id: result.id, workloadHash: result.workloadHash, status: 'ok' }
				: {
						id: result.id,
						workloadHash: result.workloadHash,
						status: 'skipped',
						reason: result.reason,
					}
		),
		hidden: false,
		submittedAt,
	};
}

export function runSummary(record: RunRecord): RunSummary {
	return {
		runId: record.id,
		login: record.login,
		profileHash: record.profileHash,
		rocksdbJsVersion: record.rocksdbJsVersion,
		runtime: { name: record.runtimeName, version: record.runtimeVersion },
		suite: { version: record.suiteVersion, mode: record.suiteMode },
		results: record.results,
		submittedAt: new Date(record.submittedAt).toISOString(),
	};
}
