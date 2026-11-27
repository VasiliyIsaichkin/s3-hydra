const semVer = /^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*))?$/;

type VersionFiles = {
	cargo    : string;
	lock     : string;
	chart    : string;
	manifest : string;
};

const files = {
	cargo    : 'Cargo.toml',
	lock     : 'Cargo.lock',
	chart    : 'charts/s3-hydra/Chart.yaml',
	manifest : 'package.json',
} as const;

function assertVersion(value: string): void {
	const match = value.length <= 127 ? semVer.exec(value) : null;

	if (!match || match[0] !== value || match[1]?.split('.').some((part) => /^0[0-9]+$/.test(part))) {
		throw new Error('Expected an OCI-compatible SemVer such as 0.2.0 or 0.2.0-rc.1');
	}
}

export function verifyRelease(contents: VersionFiles, tag?: string): string {
	const cargo = Bun.TOML.parse(contents.cargo) as { package?: { name: string; version: string } };
	const lock = Bun.TOML.parse(contents.lock) as { package?: { name: string; version: string; source?: string }[] };
	const chart = Bun.YAML.parse(contents.chart) as { name?: string; version?: string; appVersion?: string };
	const manifest = JSON.parse(contents.manifest) as { version?: string };
	const version = cargo.package?.version;

	if (cargo.package?.name !== 's3-hydra' || typeof version !== 'string') throw new Error('Cargo package identity missing');
	assertVersion(version);

	const matches = lock.package?.filter((pkg) => pkg.name === 's3-hydra' && !pkg.source);

	if (matches?.length !== 1 || matches[0].version !== version) throw new Error('Cargo.lock version differs from Cargo.toml');
	if (chart.name !== 's3-hydra' || chart.version !== version || chart.appVersion !== 'v' + version) {
		throw new Error('Chart version or appVersion differs from Cargo.toml');
	}

	if (manifest.version !== version) throw new Error('Workspace version differs from Cargo.toml');
	if (tag !== undefined && tag !== 'v' + version) throw new Error('Release tag differs from Cargo.toml');

	return version;
}

export function bumpRelease(contents: VersionFiles, next: string): VersionFiles {
	const previous = verifyRelease(contents);

	assertVersion(next);

	if (Bun.semver.order(previous, next) >= 0) throw new Error('The release version must increase');

	const result = {
		cargo    : contents.cargo.replace(/(\[package\][\s\S]*?\nversion = ")[^"]+(")/, (_, start, end) => start + next + end),
		lock     : contents.lock.replace(/(\[\[package\]\]\r?\nname = "s3-hydra"\r?\nversion = ")[^"]+(")/, (_, start, end) => start + next + end),
		chart    : contents.chart.replace(/^version: .+$/m, 'version: ' + next).replace(/^appVersion: .+$/m, 'appVersion: "v' + next + '"'),
		manifest : contents.manifest.replace(/("version"\s*:\s*")[^"]+(")/, (_, start, end) => start + next + end),
	};

	verifyRelease(result, 'v' + next);

	return result;
}

async function main(): Promise<void> {
	const [command, value, ...extra] = process.argv.slice(2).filter((arg) => arg !== '--');

	if (extra.length || (command !== 'check' && (command !== 'set' || !value))) throw new Error('Use check [vVERSION] or set VERSION');

	const contents = {
		cargo    : await Bun.file(files.cargo).text(),
		lock     : await Bun.file(files.lock).text(),
		chart    : await Bun.file(files.chart).text(),
		manifest : await Bun.file(files.manifest).text(),
	};

	if (command === 'check') {
		console.log(verifyRelease(contents, value));

		return;
	}

	if (!value) throw new Error('A new release version is required');

	const next = bumpRelease(contents, value);

	// All new document contents are checked before any of them is written.
	for (const file of ['cargo', 'lock', 'chart', 'manifest'] as const) await Bun.write(files[file], next[file]);
	console.log(verifyRelease(next));
}

if (import.meta.main) await main();
