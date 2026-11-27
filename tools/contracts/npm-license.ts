type PublishedPackage = {
	name?       : string;
	version?    : string;
	gitHead?    : string;
	repository? : string | { url?: string };
};

/** Читает upstream license только на точном commit опубликованной npm-версии. */
export async function publishedLicense(name: string, version: string): Promise<{ file: string; text: string }[]> {
	try {
		const response = await fetch(`https://registry.npmjs.org/${encodeURIComponent(name)}/${encodeURIComponent(version)}`, {
			signal: AbortSignal.timeout(15000),
		});

		if (!response.ok) return [];

		const metadata = (await response.json()) as PublishedPackage;
		const repository = typeof metadata.repository === 'string' ? metadata.repository : metadata.repository?.url;
		const repo = repository?.replace(/^git\+/, '').match(/^(?:https?|git):\/\/github\.com\/([\w.-]+\/[\w.-]+?)(?:\.git)?\/?$/)?.[1];

		if (metadata.name !== name || metadata.version !== version || !repo || !/^[a-f0-9]{40}$/.test(metadata.gitHead ?? '')) return [];

		for (const filename of ['LICENSE', 'LICENSE.md', 'LICENSE.txt', 'LICENSE-MIT', 'COPYING']) {
			const file = `https://raw.githubusercontent.com/${repo}/${metadata.gitHead}/${filename}`;
			const license = await fetch(file, { signal: AbortSignal.timeout(15000) });

			if (!license.ok) continue;

			return [{ file, text: await license.text() }];
		}
	} catch {
		// Отсутствие остаётся в missingNpmLicenseText; main не подставляется.
	}

	return [];
}
