import { type ChildProcess, spawn, spawnSync, type SpawnOptions } from 'node:child_process';

export interface ChildOutcome {
	code: number | null;
	signal: NodeJS.Signals | null;
	timedOut: boolean;
}

let activeChild: ChildProcess | undefined;

function hasExited(child: ChildProcess): boolean {
	return child.pid === undefined || child.exitCode !== null || child.signalCode !== null;
}

/**
 * On Windows a `shell: true` child is `cmd.exe`, and killing it leaves the program it started running,
 * so the whole tree is killed. Returns false when the tree may still be running.
 */
function killTree(child: ChildProcess): boolean {
	if (process.platform === 'win32' && child.pid !== undefined) {
		const result = spawnSync('taskkill', ['/T', '/F', '/PID', String(child.pid)], {
			stdio: 'ignore',
			timeout: 10_000,
		});
		if (result.status === 0) {
			return true;
		}
	}
	child.kill('SIGKILL');
	return process.platform !== 'win32';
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
		const child = spawn(command, args, options);
		activeChild = child;
		let timedOut = false;
		const timer = setTimeout(() => {
			timedOut = true;
			killTree(child);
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
 * if that cannot be confirmed within `waitMs`. Resolves `true` at once when there is no child.
 */
export function stopActiveChild(waitMs: number): Promise<boolean> {
	const child = activeChild;
	if (!child || hasExited(child)) {
		return Promise.resolve(true);
	}
	return new Promise((resolveStopped) => {
		const timer = setTimeout(() => resolveStopped(false), waitMs);
		const treeKilled = killTree(child);
		child.once('exit', () => {
			clearTimeout(timer);
			resolveStopped(treeKilled);
		});
		if (hasExited(child)) {
			clearTimeout(timer);
			resolveStopped(treeKilled);
		}
	});
}
