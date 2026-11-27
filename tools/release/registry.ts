import assert from 'node:assert/strict';

type PackageRef = { name: string; tag: string };

async function request(path: string, token: string) {
	return fetch('https://api.github.com' + path, {
		headers  : { Authorization: 'Bearer ' + token, Accept: 'application/vnd.github+json' },
		redirect : 'error',
		signal   : AbortSignal.timeout(15_000),
	});
}

async function packageHasTag(scope: string, pkg: PackageRef, token: string) {
	const base = scope + '/packages/container/' + encodeURIComponent(pkg.name) + '/versions?per_page=100';

	for (let page = 1; ; page += 1) {
		const response = await request(base + '&page=' + page, token);

		if (page === 1 && response.status === 404) return false;
		if (!response.ok) throw new Error('GHCR package lookup failed for ' + pkg.name + ' (HTTP ' + response.status + ')');

		const versions = (await response.json()) as { metadata?: { container?: { tags?: string[] } } }[];

		if (!Array.isArray(versions)) throw new Error('Invalid GitHub package response');
		if (versions.some((version) => version.metadata?.container?.tags?.includes(pkg.tag))) return true;
		if (!response.headers.get('link')?.includes('rel="next"')) return false;
	}
}

export async function publishedTags(repository: string, tag: string, token: string) {
	const [owner, repo, ...extra] = repository.split('/');

	assert.ok(owner && /^[A-Za-z0-9][A-Za-z0-9-]*$/.test(owner) && repo?.toLowerCase() === 's3-hydra' && !extra.length, 'Use an s3-hydra repository');
	assert.match(tag, /^v[0-9][A-Za-z0-9.-]*$/);
	assert.ok(token, 'Package preflight requires scoped GitHub credentials');

	const account = await request('/users/' + owner, token);

	if (!account.ok) throw new Error('GitHub package owner lookup failed (HTTP ' + account.status + ')');

	const { type } = (await account.json()) as { type: string };
	const scope = (type === 'Organization' ? '/orgs/' : '/users/') + owner;

	if (type !== 'Organization' && type !== 'User') throw new Error('Unknown GitHub account type');

	const [image, chart] = await Promise.all([
		packageHasTag(scope, { name: 's3-hydra', tag }, token),
		packageHasTag(scope, { name: 'charts/s3-hydra', tag: tag.slice(1) }, token),
	]);

	return { image, chart };
}

if (import.meta.main) {
	const [, , repository, tag] = process.argv;

	if (!repository || !tag) throw new Error('Usage: registry OWNER/s3-hydra vVERSION');
	console.log(JSON.stringify(await publishedTags(repository, tag, process.env.GH_TOKEN ?? '')));
}
