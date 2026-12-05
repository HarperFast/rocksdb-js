import { type ChildProcess, spawn, spawnSync, type SpawnOptions } from 'node:child_process';

export interface ChildOutcome {
	code: number | null;
	signal: NodeJS.Signals | null;
	timedOut: boolean;
	/** Captured only when `stdio` pipes stderr. */
	stderr: string;
}

let activeChild: ChildProcess | undefined;

function hasExited(child: ChildProcess): boolean {
	return child.pid === undefined || child.exitCode !== null || child.signalCode !== null;
}

/**
 * On Windows a `shell: true` child is `cmd.exe`, and killing it leaves the program it started running,
 * so the whole tree is killed.
 */
function killTree(child: ChildProcess): void {
	if (process.platform === 'win32' && child.pid !== undefined) {
		spawnSync('taskkill', ['/T', '/F', '/PID', String(child.pid)], { stdio: 'ignore' });
	} else {
		child.kill('SIGKILL');
	}
}

/**
 * Spawns a child the run waits on, killing it at `timeoutMs`. Only one runs at a time, so a signal
 * handler can find it with `stopActiveChild()`. Resolves on `close`, once piped stderr is complete.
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
		let stderr = '';
		child.stderr?.setEncoding('utf8').on('data', (chunk: string) => {
			stderr = (stderr + chunk).slice(-4000);
		});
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
		child.on('exit', release);
		child.on('close', (code, signal) => {
			release();
			resolveOutcome({ code, signal, timedOut, stderr });
		});
	});
}

/**
 * Kills the running child and resolves `true` once it has exited, or `false` if it is still running
 * after `waitMs`. Resolves `true` at once when there is no child.
 */
export function stopActiveChild(waitMs: number): Promise<boolean> {
	const child = activeChild;
	if (!child || hasExited(child)) {
		return Promise.resolve(true);
	}
	return new Promise((resolveStopped) => {
		const timer = setTimeout(() => resolveStopped(hasExited(child)), waitMs);
		child.once('exit', () => {
			clearTimeout(timer);
			resolveStopped(true);
		});
		killTree(child);
	});
}
