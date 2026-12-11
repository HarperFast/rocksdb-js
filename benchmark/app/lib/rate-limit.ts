import { ApiError } from './errors.ts';

export interface RateRule {
	scope: string;
	limit: number;
	windowMs: number;
}

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

/**
 * Fixed windows. The longest must not outlast the `RateLimit` table's expiration, which ages a
 * window's row out after its last write.
 */
export const RATE_RULES = {
	/** Every token exchange, before any GitHub call. */
	exchange: { scope: 'exchange', limit: 60, windowMs: MINUTE },
	/** Token exchanges per client address, before any GitHub call. */
	exchangeAddress: { scope: 'exchange-address', limit: 30, windowMs: HOUR },
	/** Token exchanges per GitHub account, once the token check names it. */
	exchangeAccount: { scope: 'exchange-account', limit: 20, windowMs: DAY },
	/** Membership-checked requests other than submissions (`whoami`, hiding a run), per account. */
	account: { scope: 'account', limit: 600, windowMs: HOUR },
	/** Submissions per account; each can cost npm and GitHub calls. */
	submit: { scope: 'submit', limit: 120, windowMs: HOUR },
} as const satisfies Record<string, RateRule>;

export const LONGEST_WINDOW_MS = DAY;

/**
 * Counters that admit at most `limit` reservations per key. `reserve` must be atomic across every
 * worker thread: two callers must never both take the last slot.
 */
export interface CounterStore {
	/** Takes one slot under `key` and returns true, or returns false when all `limit` are taken. */
	reserve(key: string, limit: number): Promise<boolean>;
}

export function rateLimitKey(rule: RateRule, subject: string | number, now: number): string {
	return `${rule.scope}:${subject}:${Math.floor(now / rule.windowMs)}`;
}

/** Takes a slot of `rule` for `subject`, or refuses with 429. A taken slot is never given back. */
export async function reserve(
	store: CounterStore,
	rule: RateRule,
	subject: string | number,
	now: number
): Promise<void> {
	if (!(await store.reserve(rateLimitKey(rule, subject, now), rule.limit))) {
		throw new ApiError(429, 'rate-limited', 'Too many requests; try again later');
	}
}
