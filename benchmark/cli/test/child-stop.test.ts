import { refuseNewChildren, runChild } from '../src/child.ts';
import { describe, expect, it } from 'vitest';

// Its own file: the refusal is permanent for the process, so it would leak into other tests.
describe('refuseNewChildren', () => {
	it('makes every later child refuse to start', async () => {
		refuseNewChildren();
		await expect(
			runChild(process.execPath, ['-e', ''], { stdio: 'ignore' }, 30_000)
		).rejects.toThrow(/Stopping/);
	});
});
