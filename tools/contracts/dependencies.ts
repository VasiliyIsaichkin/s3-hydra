// Локальные notices и проверка известных advisories; не обещает отсутствие уязвимостей.
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readdirSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';

import { publishedLicense } from './npm-license';

type Package = {
	name          : string;
	version       : string;
	source        : string | null;
	manifest_path : string;
	repository    : string | null;
	license       : string | null;
	license_file  : string | null;
};

type Inventory = { name: string; version: string; source: string | null; license: string | null; texts: { file: string; sha256: string }[] };

const evidence = resolve('.local/p00');

mkdirSync(evidence, { recursive: true });

const metadata = Bun.spawnSync(['cargo', 'metadata', '--locked', '--format-version', '1'], { stdout: 'pipe', stderr: 'pipe' });

if (metadata.exitCode !== 0) throw new Error('cargo metadata failed');
await Bun.write(join(evidence, 'cargo-metadata.json'), metadata.stdout);

const { packages } = JSON.parse(new TextDecoder().decode(metadata.stdout)) as { packages: Package[] };
const inventory: Inventory[] = [];
const notices = new Map<string, { text: string; packages: Set<string> }>();
const upstream = new Map<string, Promise<{ file: string; text: string }[]>>();

for (const pkg of packages.filter((pkg) => pkg.source !== null).sort((a, b) => a.name.localeCompare(b.name))) {
	let directory = dirname(pkg.manifest_path);

	const candidates = new Set<string>();

	if (pkg.license_file && existsSync(pkg.license_file)) candidates.add(pkg.license_file);
	// Git workspace members can inherit their license texts from the repository root.
	for (let depth = 0; depth < 4; depth++) {
		for (const entry of readdirSync(directory, { withFileTypes: true })) {
			if (entry.isFile() && /^(licen[cs]e|copying|notice|copyright|authors|third.party.notices)([._-]|$)/i.test(entry.name)) {
				candidates.add(join(directory, entry.name));
			}
		}

		if (candidates.size > 0 || !pkg.source?.startsWith('git+')) break;
		directory = dirname(directory);
	}

	const texts: Inventory['texts'] = [];

	for (const file of candidates) {
		const bytes = await Bun.file(file).bytes();
		const sha256 = createHash('sha256').update(bytes).digest('hex');
		const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);

		texts.push({ file: file.slice(dirname(pkg.manifest_path).length + 1), sha256 });

		const notice = notices.get(sha256) ?? { text, packages: new Set<string>() };

		notice.packages.add(`${pkg.name}@${pkg.version} (${pkg.license ?? 'license unspecified'})`);
		notices.set(sha256, notice);
	}

	if (texts.length === 0 && pkg.repository) {
		const vcs = (await Bun.file(join(dirname(pkg.manifest_path), '.cargo_vcs_info.json'))
			.json()
			.catch(() => null)) as { git: { sha1: string } } | null;
		const repository = /^https:\/\/github.com\/([^/]+\/[^/]+?)(?:\.git)?\/?$/.exec(pkg.repository)?.[1];

		if (vcs && repository && /^[a-f0-9]{40}$/.test(vcs.git.sha1)) {
			const key = `${repository}/${vcs.git.sha1}`;

			if (!upstream.has(key))
				upstream.set(
					key,
					(async () => {
						const collected: { file: string; text: string }[] = [];

						for (const name of [
							'LICENSE',
							'LICENSE-MIT',
							'LICENSE-APACHE',
							'LICENSE.txt',
							'LICENSE.md',
							'LICENSE_MIT.txt',
							'LICENSE_APACHE_2_0.txt',
							'LICENSE_BOOST_1_0.txt',
							'COPYING',
							'NOTICE',
						]) {
							const file = `https://raw.githubusercontent.com/${key}/${name}`;

							try {
								const response = await fetch(file, { signal: AbortSignal.timeout(15000) });

								if (response.ok) collected.push({ file, text: await response.text() });
							} catch {
								/* Отсутствие текста остаётся явным ограничением отчёта. */
							}
						}

						return collected;
					})(),
				);

			for (const { file, text } of await upstream.get(key)!) {
				const sha256 = createHash('sha256').update(text).digest('hex');

				texts.push({ file, sha256 });

				const notice = notices.get(sha256) ?? { text, packages: new Set<string>() };

				notice.packages.add(`${pkg.name}@${pkg.version} (${pkg.license ?? 'license unspecified'})`);
				notices.set(sha256, notice);
			}
		}
	}

	inventory.push({ name: pkg.name, version: pkg.version, source: pkg.source, license: pkg.license, texts });
}

const npmInventory: { name: string; version: string; license: string | null; texts: { file: string; sha256: string }[] }[] = [];
const npmSeen = new Set<string>();

for (const cwd of ['.', 'tools/contracts', 'tools/formatter']) {
	for await (const file of new Bun.Glob('node_modules/**/package.json').scan({ cwd, onlyFiles: true, dot: true })) {
		const path = resolve(cwd, file);
		const pkg = (await Bun.file(path).json()) as { name?: string; version?: string; license?: unknown };

		if (!pkg.name || !pkg.version || npmSeen.has(`${pkg.name}@${pkg.version}`)) continue;
		npmSeen.add(`${pkg.name}@${pkg.version}`);

		const entry = {
			name    : pkg.name,
			version : pkg.version,
			license : typeof pkg.license === 'string' ? pkg.license : null,
			texts   : [] as { file: string; sha256: string }[],
		};

		for (const name of readdirSync(dirname(path))) {
			const candidate = join(dirname(path), name);

			if (!/^(licen[cs]e|copying|notice|copyright|third.party.notices)([._-]|$)/i.test(name) || !Bun.file(candidate).size) continue;

			const bytes = await Bun.file(candidate)
				.bytes()
				.catch(() => null);

			if (!bytes) continue;

			const sha256 = createHash('sha256').update(bytes).digest('hex');
			const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);

			entry.texts.push({ file: name, sha256 });

			const notice = notices.get(sha256) ?? { text, packages: new Set<string>() };

			notice.packages.add(`npm:${pkg.name}@${pkg.version} (${entry.license ?? 'license unspecified'})`);
			notices.set(sha256, notice);
		}

		if (entry.texts.length === 0) {
			for (const { file, text } of await publishedLicense(pkg.name, pkg.version)) {
				const sha256 = createHash('sha256').update(text).digest('hex');

				entry.texts.push({ file, sha256 });

				const notice = notices.get(sha256) ?? { text, packages: new Set<string>() };

				notice.packages.add(`npm:${pkg.name}@${pkg.version} (${entry.license ?? 'license unspecified'})`);
				notices.set(sha256, notice);
			}
		}

		npmInventory.push(entry);
	}
}

mkdirSync('docs/licenses', { recursive: true });

const licenseText = [
	`Лицензии и уведомления зависимостей Cargo.lock и локального npm tooling. Собрано ${new Date().toISOString().slice(0, 10)}.`,
	'Это тексты upstream. Собственный код s3-hydra имеет лицензию MIT.',
	...[...notices].map(([hash, notice]) => `\nSHA-256 исходного текста: ${hash}\n${[...notice.packages].sort().join('\n')}\n\n${notice.text}`),
]
	.join('\n')
	.replace(/[\t ]+$/gm, '')
	.replaceAll('\r\n', '\n');

await Bun.write('docs/licenses/THIRD-PARTY-NOTICES.txt', licenseText.trimEnd() + '\n');

const results: { packages: string[]; response?: unknown; limitation?: string }[] = [];

for (let offset = 0; offset < inventory.length; offset += 100) {
	const batch = inventory.slice(offset, offset + 100).filter((pkg) => pkg.source?.startsWith('registry+'));

	try {
		let response: Response | undefined;

		for (let attempt = 0; attempt < 3; attempt++) {
			try {
				response = await fetch('https://api.osv.dev/v1/querybatch', {
					method  : 'POST',
					headers : { 'Content-Type': 'application/json' },
					body    : JSON.stringify({
						queries: batch.map((pkg) => ({
							package : { ecosystem: 'crates.io', name: pkg.name },
							version : pkg.version,
						})),
					}),
					signal: AbortSignal.timeout(15000),
				});

				break;
			} catch (error) {
				if (attempt === 2) throw error;
			}
		}

		if (!response) throw new Error('OSV request not completed');
		if (!response.ok) throw new Error(`OSV HTTP ${response.status}`);
		results.push({ packages: batch.map((pkg) => `${pkg.name}@${pkg.version}`), response: await response.json() });
	} catch (error) {
		results.push({ packages: batch.map((pkg) => `${pkg.name}@${pkg.version}`), limitation: String(error) });
	}
}

const npm = ['.', 'tools/contracts', 'tools/formatter'].map((cwd) => {
	const result = Bun.spawnSync(['bun', 'audit', '--json'], { cwd, stdout: 'pipe', stderr: 'pipe' });

	return { cwd, exitCode: result.exitCode, stdout: new TextDecoder().decode(result.stdout), stderr: new TextDecoder().decode(result.stderr) };
});
const report = {
	checkedAt          : new Date().toISOString(),
	cargoPackages      : inventory.length,
	missingLicenseText : inventory.filter((pkg) => pkg.texts.length === 0).map((pkg) => `${pkg.name}@${pkg.version}`),
	packages           : inventory,
	osv                : results,
	npm,
	npmPackages           : npmInventory,
	missingNpmLicenseText : npmInventory.filter((pkg) => pkg.texts.length === 0).map((pkg) => `${pkg.name}@${pkg.version}`),
	limitations           : [
		'OSV проверяет известные записи для registry crate name/version, не собственный код и не git patch.',
		'Транзитивный unsafe не исключён; deny(unsafe_code) относится к собственному коду.',
		'Cargo metadata включает build/dev и target-specific зависимости, а не только фактический Windows runtime.',
		'Notices собраны на уровне пакетов; полная юридическая экспертиза встроенных third-party sources и native tools не выполнена.',
	],
};

await Bun.write(join(evidence, 'dependencies.json'), JSON.stringify(report, null, 2) + '\n');

console.log(
	JSON.stringify({
		cargoPackages      : report.cargoPackages,
		missingLicenseText : report.missingLicenseText,
		osvBatches         : results.length,
		osvFailed          : results.filter((result) => result.limitation).length,
		npm                : npm.map(({ cwd, exitCode }) => ({ cwd, exitCode })),
	}),
);
