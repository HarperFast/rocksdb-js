import { submitResult } from '../api.ts';
import { type Paths, resolveCredentials } from '../config.ts';
import type { ResultDocument } from '../result.ts';
import { powerRefusal } from './run.ts';
import { readFileSync } from 'node:fs';

export async function submitCommand(file: string, paths: Paths, force: boolean): Promise<number> {
	const document = JSON.parse(readFileSync(file, 'utf8')) as ResultDocument;
	if (
		document?.schemaVersion !== 1 ||
		!document.machine?.power ||
		typeof document.machine.power !== 'object' ||
		typeof document.rocksdbJs?.version !== 'string'
	) {
		console.error(`${file} is not a rocksdb-js-bench result document`);
		return 1;
	}
	const refusal = powerRefusal(document.machine);
	if (refusal && !force) {
		console.error(`${file} was measured ${refusal}; pass --force to submit it anyway.`);
		return 1;
	}
	const response = await submitResult(resolveCredentials(paths), document);
	console.log(
		`${document.rocksdbJs.version}: ${response.duplicate ? 'already submitted' : 'submitted'} (run ${response.runId})`
	);
	return 0;
}
