import { hideRun } from '../api.ts';
import { type Paths, resolveCredentials } from '../config.ts';

const RUN_ID = /^[0-9a-f]{64}$/;

export async function hideCommand(
	runId: string,
	paths: Paths,
	hidden: boolean,
	doFetch?: typeof fetch
): Promise<number> {
	if (!RUN_ID.test(runId)) {
		console.error(`Not a run id: ${JSON.stringify(runId)} (expected 64 lowercase hex digits)`);
		return 1;
	}
	const response = await hideRun(resolveCredentials(paths), runId, hidden, doFetch);
	console.log(`Run ${response.runId} is now ${response.hidden ? 'hidden' : 'visible'}.`);
	return 0;
}
