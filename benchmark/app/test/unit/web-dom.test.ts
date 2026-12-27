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
	parent: FakeElement | undefined;
	constructor(name: string) {
		this.name = name;
	}
	id = '';
	adopt(children: FakeElement[]) {
		for (const child of children) {
			child.parent = this;
		}
		return children;
	}
	append(...children: FakeElement[]) {
		this.children.push(...this.adopt(children));
	}
	prepend(...children: FakeElement[]) {
		this.children.unshift(...this.adopt(children));
	}
	replaceChildren(...children: FakeElement[]) {
		this.children = this.adopt(children);
	}
	remove() {
		if (this.parent) {
			this.parent.children = this.parent.children.filter((child) => child !== this);
			this.parent = undefined;
		}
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

suite('chart table failure', () => {
	test('shows the error in the panel and retries on the next open', async () => {
		const { trendChart } = await import('../../web/trend-chart.js');
		const good = { version: '2.10.0', runs: 1, hz: { median: 1, min: 1, max: 1 }, rme: 1, p99: 1 };
		let broken = true;
		const benchmark = {
			id: 'get',
			series: [
				{
					workloadHash: hash(1),
					get points() {
						return broken ? [good, null] : [good];
					},
				},
			],
		};
		broken = false;
		const card = trendChart(benchmark) as unknown as FakeElement;
		const [details] = card.all('details');
		details.open = true;
		broken = true;
		details.listeners.get('toggle')!();
		details.listeners.get('toggle')!();
		assert.strictEqual(details.all('table').length, 0);
		assert.strictEqual(details.all('p').length, 1);
		assert.match(details.all('p')[0].textContent, /^Could not build the table: /);
		broken = false;
		details.listeners.get('toggle')!();
		assert.strictEqual(details.all('table').length, 1);
		assert.strictEqual(details.all('p').length, 0);
	});
});

suite('compare view', () => {
	test('pins resolved selections and the shown release, keeping links the window cannot show', async () => {
		const location = { pathname: '/', search: '?view=compare' };
		const replaced: string[] = [];
		const pushed: string[] = [];
		const windowListeners = new Map<string, () => void>();
		const runtimes = [{ name: 'node', major: 24, runs: 1 }];
		const profiles = [hash(1), hash(2)].map((profileHash) => ({
			profileHash,
			machine: null,
			runtimes,
		}));
		let versions: string[] = [];
		const point = (version: string) => ({
			version,
			runs: 1,
			hz: { median: 1, min: 1, max: 1 },
			rme: 1,
			p99: 1,
		});
		Object.assign(globalThis, {
			location,
			history: {
				pushState: (_state: unknown, _title: string, url: string) => {
					pushed.push(url);
					location.search = url.slice(location.pathname.length);
				},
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
					: {
							benchmarks: [
								{ id: 'get', series: [{ workloadHash: hash(3), points: versions.map(point) }] },
							],
							truncated: false,
						}
			);
		const settle = () => new Promise((resolve) => setImmediate(resolve));
		const popstate = async (search: string) => {
			location.search = search;
			windowListeners.get('popstate')!();
			await settle();
		};
		const sides = `profile=${hash(1)}&runtime=node-24&profileB=${hash(2)}&runtimeB=node-24`;
		const pinnedB = `profileB=${hash(2)}&runtimeB=node-24`;
		const control = (id: string) => {
			const found = byId
				.get('filters')!
				.all('select')
				.find((candidate) => candidate.id === id)!;
			return (value: string) => {
				(found as unknown as { value: string }).value = value;
				found.listeners.get('change')!();
			};
		};
		const notes = () => byId.get('status')!.children.map((note) => note.textContent);
		try {
			await import('../../web/app.js');
			await settle();
			const pinned = `/?view=compare&${sides}`;
			assert.deepStrictEqual(replaced, [pinned]);

			await popstate(`?view=compare&profile=${hash(9)}`);
			assert.strictEqual(replaced.at(-1), `/?view=compare&profile=${hash(9)}&${pinnedB}`);
			assert.match(notes().join('\n'), /^A: the linked machine or runtime has no results/);
			await popstate('?view=compare&runtime=bun-1');
			assert.strictEqual(replaced.at(-1), `/?view=compare&runtime=bun-1&${pinnedB}`);

			versions = ['2.16.0', '2.16.1'];
			replaced.length = 0;
			await popstate('?view=compare');
			assert.deepStrictEqual(replaced, [pinned, `${pinned}&release=2.16.1`]);
			control('filter-a-profile')(hash(2));
			await settle();
			assert.strictEqual(
				pushed.at(-1),
				`/?view=compare&profile=${hash(2)}&runtime=node-24&${pinnedB}&release=2.16.1`
			);

			const linked = `?view=compare&profile=${hash(1)}&runtime=node-24&profileB=${hash(9)}`;
			await popstate(linked);
			assert.strictEqual(replaced.at(-1), `/${linked}&release=2.16.1`);
			control('filter-release')('2.16.0');
			await settle();
			assert.strictEqual(pushed.at(-1), `/${linked}&release=2.16.0`);

			await popstate(`?view=compare&${sides}&release=2.15.0`);
			assert.strictEqual(location.search, `?view=compare&${sides}&release=2.15.0`);
			assert.ok(notes().includes('Release 2.15.0 is not common to both; showing 2.16.1.'));

			await popstate(`?profile=${hash(9)}`);
			assert.strictEqual(location.search, `?profile=${hash(9)}`);
			assert.ok(notes().some((note) => note.startsWith('The linked machine or runtime has no')));
		} finally {
			globalThis.fetch = fetched;
		}
	});
});
