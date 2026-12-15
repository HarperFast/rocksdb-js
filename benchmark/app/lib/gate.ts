import { ApiError } from './errors.ts';

export interface Gate {
	run<T>(work: () => Promise<T>): Promise<T>;
}

/**
 * Runs at most `limit` tasks at once and queues up to `queueLimit` more; past that it refuses with
 * 503. Work on one thread gains no throughput from overlapping, only peak memory, so this bounds
 * the memory of a burst without slowing a steady stream.
 */
export function createGate(limit: number, queueLimit: number): Gate {
	let running = 0;
	const waiting: Array<() => void> = [];
	return {
		async run(work) {
			if (running >= limit) {
				if (waiting.length >= queueLimit) {
					throw new ApiError(503, 'busy', 'The server is busy; try again shortly');
				}
				await new Promise<void>((resolve) => waiting.push(resolve));
			} else {
				running++;
			}
			try {
				return await work();
			} finally {
				const next = waiting.shift();
				if (next) {
					next();
				} else {
					running--;
				}
			}
		},
	};
}
