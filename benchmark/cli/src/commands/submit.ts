import { submitResult } from '../api.ts';
import { type Paths, resolveCredentials } from '../config.ts';
import type { ResultDocument } from '../result.ts';
import { readFileSync } from 'node:fs';

export async function submitCommand(file: string, paths: Paths): Promise<number> {
	const document = JSON.parse(readFileSync(file, 'utf8')) as ResultDocument;
	if (document?.schemaVersion !== 1) {
		console.error(`${file} is not a rocksdb-js-bench result document`);
		return 1;
	}
	const response = await submitResult(resolveCredentials(paths), document);
	console.log(
		`${document.rocksdbJs.version}: ${response.duplicate ? 'already submitted' : 'submitted'} (run ${response.runId})`
	);
	return 0;
}
