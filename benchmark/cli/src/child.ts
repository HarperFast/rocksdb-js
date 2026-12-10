import { type ChildProcess, spawn, spawnSync, type SpawnOptions } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';

export interface ChildOutcome {
	code: number | null;
	signal: NodeJS.Signals | null;
	timedOut: boolean;
}

const KILL_TIMEOUT_MS = 10_000;
const GROUP_POLL_MS = 50;

interface Active {
	child: ChildProcess;
	/** Settles once the child, and on POSIX its whole process group, is gone or given up on. */
	done: Promise<void>;
}

let active: Active | undefined;
let orphaned = false;
let stopRequested = false;

/**
 * True once a kill could not be confirmed to reach a child's whole tree. Nothing that child may still
 * be using (the run lock, its install) may then be released or deleted.
 */
export function childMayBeRunning(): boolean {
	return orphaned;
}

/** True when no child is running and none was left behind, so what a run owns may be released. */
export function childrenStopped(): boolean {
	return active === undefined && !orphaned;
}

function groupAlive(pid: number): boolean {
	try {
		process.kill(-pid, 0);
		return true;
	} catch (error) {
		return (error as NodeJS.ErrnoException).code !== 'ESRCH';
	}
}

/**
 * Kills the child and everything it started: `npm` may be a shim or wrapper that starts the real
 * process, and on Windows a `shell: true` child is `cmd.exe`. On POSIX the child leads its own
 * process group (`runChild` spawns it detached), so the group is killed; `reapGroup` confirms it is
 * gone. Returns false when the tree may still be running.
 */
function killTree(child: ChildProcess, timeoutMs: number): boolean {
	let killed = true;
	if (child.pid !== undefined) {
		if (process.platform === 'win32') {
			const result = spawnSync('taskkill', ['/T', '/F', '/PID', String(child.pid)], {
				stdio: 'ignore',
				timeout: timeoutMs,
			});
			// Fails closed: a nonzero status, even "not found", cannot show the tree is gone.
			killed = result.status === 0;
		} else {
			try {
				process.kill(-child.pid, 'SIGKILL');
			} catch (error) {
				// ESRCH means the group is already gone; anything else (EPERM) leaves it running.
				killed = (error as NodeJS.ErrnoException).code === 'ESRCH';
			}
		}
	}
	child.kill('SIGKILL');
	orphaned ||= !killed;
	return killed;
}

/**
 * After the leader exits, any process left in its group (a wrapper's real npm, say) is killed and
 * waited for, so ownership never ends while one is still running. Returns false if one outlives it.
 */
async function reapGroup(pid: number | undefined): Promise<boolean> {
	if (process.platform === 'win32' || pid === undefined || !groupAlive(pid)) {
		return true;
	}
	const deadline = performance.now() + KILL_TIMEOUT_MS;
	while (groupAlive(pid)) {
		if (performance.now() >= deadline) {
			orphaned = true;
			return false;
		}
		try {
			process.kill(-pid, 'SIGKILL');
		} catch {}
		await delay(GROUP_POLL_MS);
	}
	return true;
}

/** Makes every later `runChild` reject: a shutdown must not race a child starting behind it. */
export function refuseNewChildren(): void {
	stopRequested = true;
}

const unconfirmed = () => new Error('A child process could not be confirmed stopped');

/**
 * Spawns a child the run waits on, killing it at `timeoutMs`. Only one runs at a time, so a signal
 * handler can find it with `stopActiveChild()`. Resolves once the child and its process group are
 * gone, not on `close`: a process the child started may hold its stdio open indefinitely.
 */
export function runChild(
	command: string,
	args: string[],
	options: SpawnOptions,
	timeoutMs: number
): Promise<ChildOutcome> {
	if (stopRequested) {
		return Promise.reject(new Error('Stopping; not starting another process'));
	}
	// stopActiveChild tracks one child.
	if (active) {
		return Promise.reject(new Error('Another child process is still running'));
	}
	const child = spawn(command, args, {
		...options,
		detached: process.platform !== 'win32',
	});
	let timedOut = false;
	let timer: NodeJS.Timeout | undefined;
	let giveUp: NodeJS.Timeout | undefined;
	let finish!: () => void;
	const entry: Active = { child, done: new Promise<void>((resolve) => (finish = resolve)) };
	active = entry;
	const outcome = new Promise<ChildOutcome>((resolveOutcome, rejectOutcome) => {
		// Ownership ends before the caller resumes, so it can start its next child straight away.
		const settle = (result: ChildOutcome | Error) => {
			clearTimeout(timer);
			clearTimeout(giveUp);
			if (active === entry) {
				active = undefined;
			}
			finish();
			if (result instanceof Error) {
				rejectOutcome(result);
			} else {
				resolveOutcome(result);
			}
		};
		timer = setTimeout(() => {
			timedOut = true;
			killTree(child, KILL_TIMEOUT_MS);
			// A child SIGKILL cannot end (uninterruptible I/O) may never exit.
			giveUp = setTimeout(() => {
				orphaned = true;
				// Keeps the unkillable child from holding the CLI open; the lock stays held.
				child.unref();
				for (const stream of child.stdio) {
					(stream as { unref?: () => void } | null)?.unref?.();
				}
				settle(unconfirmed());
			}, KILL_TIMEOUT_MS);
		}, timeoutMs);
		// A failed kill also emits `error`; only a failed spawn means there is no child to wait for.
		child.on('error', (error) => {
			if (child.pid === undefined) {
				settle(error);
			}
		});
		child.on('exit', (code, signal) => {
			// A deadline passing while the group is reaped would discard a run that finished.
			clearTimeout(timer);
			clearTimeout(giveUp);
			void reapGroup(child.pid).then((reaped) =>
				settle(reaped ? { code, signal, timedOut } : unconfirmed())
			);
		});
	});
	return outcome;
}

/**
 * Kills the running child and resolves `true` once it and anything it started are gone, or `false`
 * if that cannot be confirmed within `waitMs` or an earlier kill already could not be.
 */
export async function stopActiveChild(waitMs: number): Promise<boolean> {
	const entry = active;
	if (entry) {
		const deadline = performance.now() + waitMs;
		killTree(entry.child, waitMs);
		const finished = await Promise.race([
			entry.done.then(() => true),
			delay(Math.max(0, deadline - performance.now()), false, { ref: false }),
		]);
		if (!finished) {
			orphaned = true;
			return false;
		}
	}
	return !orphaned;
}
