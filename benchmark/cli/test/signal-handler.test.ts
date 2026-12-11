import { signalHandler } from '../src/commands/run.ts';
import { afterEach, describe, expect, it, vi } from 'vitest';

function setup({ childStopped = true, stoppedNow = false } = {}) {
	let resolveStop!: (stopped: boolean) => void;
	const stopChild = vi.fn(() => new Promise<boolean>((resolve) => (resolveStop = resolve)));
	const release = vi.fn();
	const exit = vi.fn();
	const clock = { now: 0 };
	const onSignal = signalHandler({
		keptLockMessage: 'kept',
		release,
		stopChild,
		stopped: () => stoppedNow,
		exit: exit as unknown as (code: number) => never,
		now: () => clock.now,
	});
	return { onSignal, stopChild, release, exit, clock, finishStop: () => resolveStop(childStopped) };
}

// Its own file: the handler refuses new children for the rest of the process.
describe('signalHandler', () => {
	const error = vi.spyOn(console, 'error').mockImplementation(() => {});
	afterEach(() => error.mockClear());

	it('waits for the child on the first signal, then releases the run', async () => {
		const { onSignal, release, exit, finishStop } = setup();
		onSignal('SIGINT');
		expect(exit).not.toHaveBeenCalled();
		finishStop();
		await vi.waitFor(() => expect(exit).toHaveBeenCalledWith(130));
		expect(release).toHaveBeenCalledOnce();
	});

	it('keeps the lock when the first signal cannot confirm the child stopped', async () => {
		const { onSignal, release, exit, finishStop } = setup({ childStopped: false });
		onSignal('SIGHUP');
		finishStop();
		await vi.waitFor(() => expect(exit).toHaveBeenCalledWith(129));
		expect(release).not.toHaveBeenCalled();
		expect(error).toHaveBeenCalledWith('kept');
	});

	it('counts a copy forwarded with the first signal as the same signal', () => {
		const { onSignal, stopChild, release, exit, clock } = setup({ stoppedNow: false });
		onSignal('SIGINT');
		clock.now = 5;
		onSignal('SIGINT');
		expect(stopChild).toHaveBeenCalledOnce();
		expect(exit).not.toHaveBeenCalled();
		expect(release).not.toHaveBeenCalled();
	});

	it('exits at once on a second signal, keeping the lock while the child may run', () => {
		const { onSignal, stopChild, release, exit, clock } = setup({ stoppedNow: false });
		onSignal('SIGINT');
		clock.now = 1_000;
		onSignal('SIGINT');
		expect(stopChild).toHaveBeenCalledOnce();
		expect(exit).toHaveBeenCalledWith(130);
		expect(release).not.toHaveBeenCalled();
		expect(error).toHaveBeenCalledWith('kept');
	});

	it('exits on a quick deliberate second press', () => {
		const { onSignal, exit, clock } = setup({ stoppedNow: false });
		onSignal('SIGINT');
		clock.now = 150;
		onSignal('SIGINT');
		expect(exit).toHaveBeenCalledWith(130);
	});

	it('releases the run on a second signal once the child is already gone', () => {
		const { onSignal, release, exit, clock } = setup({ stoppedNow: true });
		onSignal('SIGTERM');
		clock.now = 1_000;
		onSignal('SIGTERM');
		expect(exit).toHaveBeenCalledWith(143);
		expect(release).toHaveBeenCalledOnce();
	});
});
