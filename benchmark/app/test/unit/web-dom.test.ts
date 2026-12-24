import assert from 'node:assert';
import { suite, test } from 'node:test';

class FakeElement {
	children: FakeElement[] = [];
	listeners = new Map<string, () => void>();
	classList = { add() {}, remove() {}, toggle() {} };
	style = { setProperty() {} };
	dataset = {};
	className = '';
	textContent = '';
	open = false;
	name: string;
	constructor(name: string) {
		this.name = name;
	}
	append(...children: FakeElement[]) {
		this.children.push(...children);
	}
	prepend(...children: FakeElement[]) {
		this.children.unshift(...children);
	}
	replaceChildren(...children: FakeElement[]) {
		this.children = children;
	}
	addEventListener(type: string, listener: () => void) {
		this.listeners.set(type, listener);
	}
	setAttribute() {}
	contains() {
		return false;
	}
	all(name: string): FakeElement[] {
		return this.children.flatMap((child) => [
			...(child.name === name ? [child] : []),
			...child.all(name),
		]);
	}
}

const byId = new Map<string, FakeElement>();
Object.assign(globalThis, {
	document: {
		createElement: (name: string) => new FakeElement(name),
		createElementNS: (_namespace: string, name: string) => new FakeElement(name),
		createTextNode: (text: string) =>
			Object.assign(new FakeElement('#text'), { textContent: text }),
		getElementById: (id: string) => {
			if (!byId.has(id)) {
				byId.set(id, new FakeElement(id));
			}
			return byId.get(id);
		},
		querySelectorAll: () => [],
		activeElement: null,
	},
});

const hash = (digit: number) => String(digit).repeat(64);

suite('trend chart', () => {
	test('builds the table on first open, with every workload, newest release first', async () => {
		const { trendChart } = await import('../../web/trend-chart.js');
		const point = (version: string) => ({
			version,
			runs: 1,
			hz: { median: 1, min: 1, max: 1 },
			rme: 1,
			p99: 1,
		});
		const series = Array.from({ length: 9 }, (_, index) => ({
			workloadHash: hash(index + 1),
			points: index === 8 ? [point('2.10.0')] : [point('2.9.0'), point('2.10.0')],
		}));
		const card = trendChart({ id: 'get', series }) as unknown as FakeElement;
		const [details] = card.all('details');
		assert.strictEqual(card.all('table').length, 0);

		const toggle = () => details.listeners.get('toggle')!();
		toggle();
		assert.strictEqual(details.all('table').length, 0);
		details.open = true;
		toggle();
		toggle();
		assert.strictEqual(details.all('table').length, 1);

		const rows = details.all('tr').slice(1);
		const names = series.map((line) => `Workload ${line.workloadHash.slice(0, 8)}`);
		assert.deepStrictEqual(
			rows.map((row) => `${row.children[0].textContent} ${row.children[1].textContent}`),
			[
				...names.map((name) => `2.10.0 ${name}`),
				...names.slice(0, 8).map((name) => `2.9.0 ${name}`),
			]
		);
	});
});

suite('compare view', () => {
	test('replaces the history entry with the resolved selections, unless a linked machine is unavailable', async () => {
		const location = { pathname: '/', search: '?view=compare' };
		const replaced: string[] = [];
		const windowListeners = new Map<string, () => void>();
		const runtimes = [{ name: 'node', major: 24, runs: 1 }];
		const profiles = [hash(1), hash(2)].map((profileHash) => ({
			profileHash,
			machine: null,
			runtimes,
		}));
		Object.assign(globalThis, {
			location,
			history: {
				pushState: () => assert.fail('rendering must not add a history entry'),
				replaceState: (_state: unknown, _title: string, url: string) => {
					replaced.push(url);
					location.search = url.slice(location.pathname.length);
				},
			},
			window: {
				addEventListener: (type: string, listener: () => void) =>
					windowListeners.set(type, listener),
			},
		});
		const fetched = globalThis.fetch;
		globalThis.fetch = async (path) =>
			Response.json(
				String(path).startsWith('/api/v1/profiles')
					? { profiles, truncated: false }
					: { benchmarks: [], truncated: false }
			);
		try {
			await import('../../web/app.js');
			const pinned = `/?view=compare&profile=${hash(1)}&runtime=node-24&profileB=${hash(2)}&runtimeB=node-24`;
			assert.deepStrictEqual(replaced, [pinned]);
			windowListeners.get('popstate')!();
			assert.deepStrictEqual(replaced, [pinned]);
			location.search = `?view=compare&profile=${hash(9)}`;
			windowListeners.get('popstate')!();
			assert.deepStrictEqual(replaced, [pinned]);
			await new Promise((resolve) => setImmediate(resolve));
		} finally {
			globalThis.fetch = fetched;
		}
	});
});
