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
	exchange: { scope: 'exchange', limit: 60, windowMs: MINUTE },
	exchangeAddress: { scope: 'exchange-address', limit: 30, windowMs: HOUR },
	exchangeAccount: { scope: 'exchange-account', limit: 20, windowMs: DAY },
	/** Membership-checked requests other than submissions (`whoami`, hiding a run). */
	account: { scope: 'account', limit: 600, windowMs: HOUR },
	/** Every submit request, taken before the document is read, so a replayed document is metered. */
	submitRequest: { scope: 'submit-request', limit: 600, windowMs: HOUR },
	/** Submissions that reach GitHub and npm. */
	submit: { scope: 'submit', limit: 120, windowMs: HOUR },
	/** Anonymous status reads per client address; each can scan and return many runs. */
	statusAddress: { scope: 'status-address', limit: 300, windowMs: HOUR },
	statusUnaddressed: { scope: 'status-unaddressed', limit: 1200, windowMs: HOUR },
} as const satisfies Record<string, RateRule>;

export const LONGEST_WINDOW_MS = DAY;

/** `reserve` must be atomic across every worker thread: two callers must never both take the last slot. */
export interface CounterStore {
	/** False when all `limit` slots of `key` are taken. */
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

/**
 * A request with no client address takes a slot of `unaddressed`, shared by every such request, or
 * skips the limit when there is none: a shared key lets a few of those requests lock out all the
 * rest, so it suits only a route that has no other bound.
 */
export async function reserveForAddress(
	store: CounterStore,
	rule: RateRule,
	address: string | undefined,
	now: number,
	unaddressed?: RateRule
): Promise<void> {
	if (address) {
		await reserve(store, rule, address, now);
	} else if (unaddressed) {
		await reserve(store, unaddressed, 'all', now);
	}
}
