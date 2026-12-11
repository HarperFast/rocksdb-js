import {
	checkAgainstManifest,
	checkDocument,
	type ResultDocument,
	validateDocument,
	validateManifest,
} from '../../lib/documents.ts';
import { ApiError } from '../../lib/errors.ts';
import { hash, resultDocument, SUITE_VERSION, suiteManifest } from '../fixtures.ts';
import assert from 'node:assert';
import { describe, test } from 'node:test';

function refusedWith(status: number, code: string) {
	return (error: unknown) =>
		error instanceof ApiError && error.statusCode === status && error.code === code;
}

describe('validateDocument', () => {
	test('accepts a complete document', () => {
		assert.deepStrictEqual(validateDocument(resultDocument()), resultDocument());
	});

	test('refuses what result.v1.json refuses', () => {
		const mutations: Array<(document: any) => void> = [
			(document) => (document.schemaVersion = 2),
			(document) => (document.results[0].latency.mean = Infinity),
			(document) => (document.results[0].latency.mean = NaN),
			(document) => (document.machine.machineId = 'not-a-uuid'),
			(document) => (document.startedAt = 'yesterday'),
			(document) => (document.extra = true),
			(document) => (document.suite.version = '0.1.0-beta.1'),
			(document) => delete document.results[0].throughput,
			(document) => (document.results[2].reason = ''),
			(document) => (document.results[2].reason = ' \t'),
			(document) => (document.runtime.version = `24.16.0-${'x'.repeat(57)}`),
			(document) => (document.runtime.version = '2147483648.0.0'),
		];
		for (const mutate of mutations) {
			const document = resultDocument();
			mutate(document);
			assert.throws(
				() => validateDocument(document),
				refusedWith(400, 'invalid-document'),
				String(mutate)
			);
		}
	});

	test('accepts the longest and highest-major runtime versions it bounds', () => {
		for (const version of [`24.16.0-${'x'.repeat(56)}`, '999999999.0.0']) {
			const document = resultDocument();
			document.runtime.version = version;
			assert.doesNotThrow(() => validateDocument(document), version);
		}
	});

	test('a non-finite number in JSON text is refused', () => {
		const text = JSON.stringify(resultDocument()).replace('"mean":0.1', '"mean":1e999');
		assert.throws(() => validateDocument(JSON.parse(text)), refusedWith(400, 'invalid-document'));
	});
});

describe('checkDocument', () => {
	test('accepts a consistent document', () => {
		checkDocument(resultDocument());
	});

	test('refuses a version npm could never have published', () => {
		for (const set of [
			(document: ResultDocument) => (document.rocksdbJs.version = '02.16.1'),
			(document: ResultDocument) => (document.rocksdbJs.prebuild.version = '2.16.01'),
			(document: ResultDocument) => (document.suite.version = `0.1.${'9'.repeat(20)}`),
		]) {
			const document = resultDocument();
			set(document);
			assert.throws(() => checkDocument(document), refusedWith(400, 'invalid-document'));
		}
	});

	test('recomputes the profile hash', () => {
		const document = resultDocument();
		document.machine.cpuCores = 16;
		assert.throws(() => checkDocument(document), refusedWith(422, 'profile-hash-mismatch'));
	});

	test('bounds every statistic', () => {
		const mutations: Array<(document: any) => void> = [
			(document) => (document.results[0].latency.sd = -1),
			(document) => (document.results[1].throughput.samplesCount = 0),
			(document) => (document.results[1].throughput.samplesCount = 1.5),
			(document) => (document.results[0].latency.min = 1),
		];
		for (const mutate of mutations) {
			const document = resultDocument();
			mutate(document);
			assert.throws(
				() => checkDocument(document),
				refusedWith(422, 'statistic-out-of-bounds'),
				String(mutate)
			);
		}
	});
});

describe('checkAgainstManifest', () => {
	test('accepts a complete run with the derived features', () => {
		checkAgainstManifest(resultDocument(), suiteManifest());
	});

	test('requires rocksdbJs.features to be the derived feature set', () => {
		for (const features of [[], ['getMany', 'futureFeature'], ['getMany', 'getMany'], ['other']]) {
			const document = resultDocument();
			document.rocksdbJs.features = features;
			assert.throws(
				() => checkAgainstManifest(document, suiteManifest()),
				refusedWith(422, 'features-mismatch'),
				JSON.stringify(features)
			);
		}
	});

	test('enforces the suite minimum release', () => {
		const manifest = suiteManifest();
		manifest.minimumVersion = '2.17.0';
		assert.throws(
			() => checkAgainstManifest(resultDocument(), manifest),
			refusedWith(422, 'release-unsupported')
		);
	});

	test('refuses an incomplete or altered result set', () => {
		const mutations: Array<(document: any) => void> = [
			(document) => document.results.pop(),
			(document) => (document.results[0].workloadHash = hash('other')),
			(document) => document.results.push(structuredClone(document.results[0])),
			(document) => (document.results[2].reason = 'feature-missing:other'),
			(document) =>
				(document.results[0] = { ...document.results[0], status: 'skipped', reason: 'flaky' }),
			(document) =>
				document.results.push({
					id: 'scan > all',
					workloadHash: hash('scan'),
					status: 'skipped',
					reason: 'x',
				}),
		];
		for (const mutate of mutations) {
			const document = resultDocument();
			mutate(document);
			assert.throws(
				() => checkAgainstManifest(document, suiteManifest()),
				refusedWith(422, 'incomplete-run'),
				String(mutate)
			);
		}
	});

	test('refuses a runtime skip with a blank reason', () => {
		const skipped = (reason: string) => {
			const document = resultDocument();
			document.suite.mode = 'full';
			document.results.push({
				id: 'scan > all',
				workloadHash: hash('scan'),
				status: 'skipped',
				reason,
			});
			return document;
		};
		checkAgainstManifest(skipped('unsupported-by-build'), suiteManifest());
		assert.throws(
			() => checkAgainstManifest(skipped(' '), suiteManifest()),
			refusedWith(422, 'incomplete-run')
		);
	});
});

describe('validateManifest', () => {
	test('accepts a published manifest', () => {
		assert.deepStrictEqual(validateManifest(suiteManifest(), SUITE_VERSION), suiteManifest());
	});

	test('refuses a manifest whose own version is not valid semver', () => {
		const manifest = { ...suiteManifest(), version: '00.1.0' };
		assert.throws(() => validateManifest(manifest, '00.1.0'), refusedWith(422, 'suite-invalid'));
	});

	test('refuses a malformed or inconsistent manifest', () => {
		const mutations: Array<(manifest: any) => void> = [
			(manifest) => (manifest.version = '0.2.0'),
			(manifest) => (manifest.features.getMany = 'not a range'),
			(manifest) => manifest.benchmarks.push(manifest.benchmarks[0]),
			(manifest) => delete manifest.minimumVersion,
			(manifest) => (manifest.benchmarks[0].workloadHash = 'x'),
			(manifest) => (manifest.package = 'other'),
			(manifest) => (manifest.minimumVersion = '02.0.0'),
			(manifest) => (manifest.minimumVersion = '99999999999999999999.0.0'),
		];
		for (const mutate of mutations) {
			const manifest = suiteManifest();
			mutate(manifest);
			assert.throws(
				() => validateManifest(manifest, SUITE_VERSION),
				refusedWith(422, 'suite-invalid'),
				String(mutate)
			);
		}
	});
});
