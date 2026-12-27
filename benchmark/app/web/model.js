// Pure view-model helpers for the dashboard: URL state, labels and the compare table. No DOM.

const HASH = /^[0-9a-f]{64}$/;
const RUNTIME = /^(node|bun)-(0|[1-9]\d{0,8})$/;

/** `node-24` ↔ `{ name: 'node', major: 24 }`. */
export function runtimeKey(runtime) {
	return `${runtime.name}-${runtime.major}`;
}

export function parseRuntimeKey(key) {
	const match = RUNTIME.exec(key ?? '');
	return match ? { name: match[1], major: Number(match[2]) } : undefined;
}

function side(parameters, suffix) {
	const profile = parameters.get(`profile${suffix}`);
	return {
		profile: profile && HASH.test(profile) ? profile : undefined,
		runtime: parseRuntimeKey(parameters.get(`runtime${suffix}`)),
	};
}

/** The view a URL query names; anything malformed is dropped, so defaults fill it in. */
export function parseState(search) {
	const parameters = new URLSearchParams(search);
	const release = parameters.get('release');
	return {
		view: parameters.get('view') === 'compare' ? 'compare' : 'trends',
		a: side(parameters, ''),
		b: side(parameters, 'B'),
		release: release && /^\d+\.\d+\.\d+$/.test(release) ? release : undefined,
	};
}

export function stateToSearch(state) {
	const parameters = new URLSearchParams();
	if (state.view === 'compare') {
		parameters.set('view', 'compare');
	}
	const add = (selection, suffix) => {
		if (selection.profile) {
			parameters.set(`profile${suffix}`, selection.profile);
		}
		if (selection.runtime) {
			parameters.set(`runtime${suffix}`, runtimeKey(selection.runtime));
		}
	};
	add(state.a, '');
	if (state.view === 'compare') {
		add(state.b, 'B');
		if (state.release) {
			parameters.set('release', state.release);
		}
	}
	const query = parameters.toString();
	return query ? `?${query}` : '';
}

/**
 * Fills a selection from the profiles list: an unknown or missing profile becomes `fallback` (or the
 * newest profile), and a runtime the profile has no runs on becomes its first runtime.
 */
export function resolveSelection(selection, profiles, fallback) {
	const profile =
		profiles.find((candidate) => candidate.profileHash === selection.profile) ??
		profiles.find((candidate) => candidate.profileHash === fallback) ??
		profiles[0];
	if (!profile) {
		return undefined;
	}
	const runtime =
		profile.runtimes.find(
			(candidate) =>
				selection.runtime &&
				candidate.name === selection.runtime.name &&
				candidate.major === selection.runtime.major
		) ?? profile.runtimes[0];
	if (!runtime) {
		return undefined;
	}
	return { profile, runtime: { name: runtime.name, major: runtime.major } };
}

const GIB = 1024 ** 3;

/** A short, human label for a machine profile. */
export function profileLabel(profile) {
	const machine = profile.machine;
	if (!machine) {
		return `Profile ${profile.profileHash.slice(0, 12)}`;
	}
	const libc = machine.libc ? ` ${machine.libc}` : '';
	return [
		machine.cpuModel,
		`${machine.cpuCores} cores`,
		`${Math.round(machine.memoryBytes / GIB)} GiB`,
		`${machine.os} ${machine.arch}${libc}`,
		`${machine.storage.device} ${machine.storage.fsType}`,
	].join(' · ');
}

export function runtimeLabel(runtime) {
	return `${runtime.name === 'bun' ? 'Bun' : 'Node.js'} ${runtime.major}`;
}

// Releases repeat across every chart and table of a response, so each is parsed once per page.
const stableVersions = new Map();

function stableVersion(version) {
	let parsed = stableVersions.get(version);
	if (parsed === undefined) {
		const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(version);
		parsed = match && [Number(match[1]), Number(match[2]), Number(match[3])];
		stableVersions.set(version, parsed);
	}
	return parsed;
}

/** Stable versions in release order, then anything else in code-unit order. */
export function compareVersions(a, b) {
	const left = stableVersion(a);
	const right = stableVersion(b);
	if (left && right) {
		for (let i = 0; i < 3; i++) {
			const difference = left[i] - right[i];
			if (difference !== 0) {
				return difference;
			}
		}
		return 0;
	}
	if (left || right) {
		return left ? -1 : 1;
	}
	return a < b ? -1 : a > b ? 1 : 0;
}

/** Every release a benchmark of the series response has a point at, in release order. */
export function releasesOf(series) {
	const versions = new Set();
	for (const benchmark of series.benchmarks) {
		for (const line of benchmark.series) {
			for (const point of line.points) {
				versions.add(point.version);
			}
		}
	}
	return [...versions].sort(compareVersions);
}

/** Releases both sides measured, newest first. */
export function commonReleases(seriesA, seriesB) {
	const releasesB = new Set(releasesOf(seriesB));
	return releasesOf(seriesA)
		.filter((version) => releasesB.has(version))
		.reverse();
}

/** B's median over A's; null when it is not a finite number (A measured zero). */
export function ratio(a, b) {
	const value = b / a;
	return Number.isFinite(value) ? value : null;
}

function pointsAt(series, release) {
	const points = new Map();
	for (const benchmark of series.benchmarks) {
		for (const line of benchmark.series) {
			const point = line.points.find((candidate) => candidate.version === release);
			if (point) {
				points.set(`${benchmark.id}\n${line.workloadHash}`, {
					id: benchmark.id,
					workloadHash: line.workloadHash,
					point,
				});
			}
		}
	}
	return points;
}

/**
 * One row per benchmark and workload both sides measured at `release`, fastest B relative to A
 * first. A benchmark measured under two workloads shows both rows, each with a hash suffix.
 */
export function compareRows(seriesA, seriesB, release) {
	const pointsA = pointsAt(seriesA, release);
	const pointsB = pointsAt(seriesB, release);
	const rows = [];
	for (const [key, a] of pointsA) {
		const b = pointsB.get(key);
		if (b) {
			rows.push({
				id: a.id,
				workloadHash: a.workloadHash,
				a: a.point,
				b: b.point,
				ratio: ratio(a.point.hz.median, b.point.hz.median),
				label: a.id,
			});
		}
	}
	const repeated = new Set(
		rows.map((row) => row.id).filter((id, index, ids) => ids.indexOf(id) !== index)
	);
	for (const row of rows) {
		row.label = repeated.has(row.id) ? `${row.id} (${row.workloadHash.slice(0, 8)})` : row.id;
	}
	return rows.sort(
		(x, y) =>
			(y.ratio ?? -Infinity) - (x.ratio ?? -Infinity) ||
			(x.id < y.id ? -1 : x.id > y.id ? 1 : 0) ||
			(x.workloadHash < y.workloadHash ? -1 : x.workloadHash > y.workloadHash ? 1 : 0)
	);
}

/** "Newest runs only, back to 3 Dec 2026", or undefined when the read covered all of history. */
export function coverageNote(response) {
	if (!response.truncated) {
		return undefined;
	}
	const from = response.coveredFrom
		? new Date(response.coveredFrom).toLocaleDateString('en', {
				day: 'numeric',
				month: 'short',
				year: 'numeric',
				timeZone: 'UTC',
			})
		: undefined;
	return from ? `Newest runs only, back to ${from}` : 'Newest runs only';
}
