import { type ChildProcess, spawn, spawnSync, type SpawnOptions } from 'node:child_process';

export interface ChildOutcome {
	code: number | null;
	signal: NodeJS.Signals | null;
	timedOut: boolean;
}

const KILL_TIMEOUT_MS = 10_000;

let activeChild: ChildProcess | undefined;
let orphaned = false;

/**
 * True once a kill could not be confirmed to reach a child's whole process tree. Nothing that child
 * may still be using (the run lock, its install) may then be released or deleted.
 */
export function childMayBeRunning(): boolean {
	return orphaned;
}

function hasExited(child: ChildProcess): boolean {
	return child.pid === undefined || child.exitCode !== null || child.signalCode !== null;
}

/**
 * Kills the child and everything it started: `npm` may be a shim or wrapper that starts the real
 * process, and on Windows a `shell: true` child is `cmd.exe`. On POSIX the child leads its own
 * process group (`runChild` spawns it detached), so the group is killed. Returns false when the
 * tree may still be running.
 */
function killTree(child: ChildProcess, timeoutMs: number): boolean {
	let killed = false;
	if (process.platform !== 'win32' && child.pid !== undefined) {
		try {
			process.kill(-child.pid, 'SIGKILL');
			killed = true;
		} catch (error) {
			// ESRCH: the whole group has already exited.
			killed = (error as NodeJS.ErrnoException).code === 'ESRCH';
		}
	} else if (child.pid !== undefined) {
		const result = spawnSync('taskkill', ['/T', '/F', '/PID', String(child.pid)], {
			stdio: 'ignore',
			timeout: timeoutMs,
		});
		// Fails closed: a nonzero status, even "not found", cannot show the tree is gone.
		killed = result.status === 0;
	}
	child.kill('SIGKILL');
	orphaned ||= !killed;
	return killed;
}

/**
 * Spawns a child the run waits on, killing it at `timeoutMs`. Only one runs at a time, so a signal
 * handler can find it with `stopActiveChild()`. Resolves on `exit`: a process the child started may
 * hold its stdio open, so waiting for `close` could wait forever.
 */
export function runChild(
	command: string,
	args: string[],
	options: SpawnOptions,
	timeoutMs: number
): Promise<ChildOutcome> {
	return new Promise((resolveOutcome, reject) => {
		const child = spawn(command, args, {
			...options,
			detached: process.platform !== 'win32',
		});
		activeChild = child;
		let timedOut = false;
		const timer = setTimeout(() => {
			timedOut = true;
			killTree(child, KILL_TIMEOUT_MS);
		}, timeoutMs);
		const release = () => {
			clearTimeout(timer);
			if (activeChild === child) {
				activeChild = undefined;
			}
		};
		// A failed kill also emits `error`; only a failed spawn means there is no child to wait for.
		child.on('error', (error) => {
			if (child.pid === undefined) {
				release();
				reject(error);
			}
		});
		child.on('exit', (code, signal) => {
			release();
			resolveOutcome({ code, signal, timedOut });
		});
	});
}

/**
 * Kills the running child and resolves `true` once it and anything it started are gone, or `false`
 * if that cannot be confirmed within `waitMs` or an earlier kill already could not be.
 */
export function stopActiveChild(waitMs: number): Promise<boolean> {
	const child = activeChild;
	if (!child || hasExited(child)) {
		return Promise.resolve(!orphaned);
	}
	return new Promise((resolveStopped) => {
		const deadline = Date.now() + waitMs;
		const treeKilled = killTree(child, waitMs);
		const timer = setTimeout(() => resolveStopped(false), Math.max(0, deadline - Date.now()));
		child.once('exit', () => {
			clearTimeout(timer);
			resolveStopped(treeKilled && !orphaned);
		});
		if (hasExited(child)) {
			clearTimeout(timer);
			resolveStopped(treeKilled && !orphaned);
		}
	});
}
