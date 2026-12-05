import { type ChildProcess, spawn, type SpawnOptions } from 'node:child_process';

export interface ChildOutcome {
	code: number | null;
	signal: NodeJS.Signals | null;
	timedOut: boolean;
	/** Captured only when `stdio` pipes stderr. */
	stderr: string;
}

let activeChild: ChildProcess | undefined;

/**
 * Spawns a child the run waits on, SIGKILLing it at `timeoutMs`. Only one runs at a time, so a signal
 * handler can find it with `stopActiveChild()`.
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
			child.kill('SIGKILL');
		}, timeoutMs);
		child.on('error', (error) => {
			activeChild = undefined;
			clearTimeout(timer);
			reject(error);
		});
		child.on('exit', (code, signal) => {
			activeChild = undefined;
			clearTimeout(timer);
			resolveOutcome({ code, signal, timedOut, stderr });
		});
	});
}

/**
 * SIGKILLs the running child and resolves `true` once it has exited, or `false` if it is still
 * running after `waitMs`. Resolves `true` at once when there is no child.
 */
export function stopActiveChild(waitMs: number): Promise<boolean> {
	const child = activeChild;
	if (!child || child.exitCode !== null || child.signalCode !== null) {
		return Promise.resolve(true);
	}
	return new Promise((resolveStopped) => {
		const timer = setTimeout(() => resolveStopped(false), waitMs);
		child.once('exit', () => {
			clearTimeout(timer);
			resolveStopped(true);
		});
		child.kill('SIGKILL');
	});
}
