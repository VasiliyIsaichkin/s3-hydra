export type CargoBatch = {
	packages    : string[];
	limitation? : string;
	response?   : { results?: { vulns?: { id: string; modified?: string }[] }[] };
};

export type CargoGraph = {
	packages : { id: string; name: string; version: string; source?: string | null; manifest_path: string }[];
	resolve  : { root: string | null; nodes: { id: string; deps: { pkg: string; dep_kinds: { kind: 'build' | 'dev' | null }[] }[] }[] };
};

export type CargoReview = { package: string; id: string; modified: string };

export function reviewedCargo(
	batches          : CargoBatch[],
	evidenceVerified : boolean,
	expectedPackages : readonly string[],
	reviews          : readonly CargoReview[] = [],
): boolean {
	if (!expectedPackages.length || batches.some((b) => !Array.isArray(b.packages))) return false;

	const expected = new Set(expectedPackages);
	const audited = batches.flatMap((b) => b.packages);

	if (
		expected.size !== expectedPackages.length ||
		audited.length !== expected.size ||
		new Set(audited).size !== audited.length ||
		audited.some((p) => !expected.has(p))
	)
		return false;

	return (
		batches.length > 0 &&
		batches.every((batch) => {
			const results = batch.response?.results;

			if (
				batch.limitation ||
				!Array.isArray(batch.packages) ||
				!batch.packages.length ||
				!Array.isArray(results) ||
				results.length !== batch.packages.length
			)
				return false;

			return results.every((result, index) => {
				if (!result || typeof result !== 'object' || Array.isArray(result) || (result.vulns !== undefined && !Array.isArray(result.vulns)))
					return false;

				if (!result.vulns?.length) return true;
				if (result.vulns.length === 1) {
					const advisory = result.vulns[0];

					if (reviews.some((entry) => entry.package === batch.packages[index] && entry.id === advisory.id && entry.modified === advisory.modified))
						return true;
				}

				return (
					evidenceVerified &&
					batch.packages[index] === 'pulldown-cmark@0.13.5' &&
					result.vulns.length === 1 &&
					result.vulns[0].id === 'RUSTSEC-2026-0433' &&
					result.vulns[0].modified === '2026-11-02T11:30:18.315201Z'
				);
			});
		})
	);
}

export function buildOnlyParser(metadata: CargoGraph): boolean {
	const root = metadata.resolve.root;
	const parser = metadata.packages.filter((p) => p.name === 'pulldown-cmark');

	if (!root || parser.length !== 1 || parser[0].version !== '0.13.5' || !parser[0].source?.startsWith('registry+')) return false;

	const nodes = new Map(metadata.resolve.nodes.map((n) => [n.id, n]));

	if (nodes.size !== metadata.resolve.nodes.length || !nodes.has(root)) return false;
	for (const node of nodes.values())
		for (const edge of node.deps) {
			if (!nodes.has(edge.pkg) || !edge.dep_kinds.length || edge.dep_kinds.some((k) => ![null, 'build', 'dev'].includes(k.kind))) return false;
		}

	const visit = (starts: string[], normalOnly: boolean) => {
		const seen = new Set<string>();
		const pending = [...starts];

		while (pending.length) {
			const id = pending.pop()!;

			if (seen.has(id)) continue;
			seen.add(id);

			for (const edge of nodes.get(id)!.deps)
				if (edge.dep_kinds.some((k) => k.kind === null || (!normalOnly && k.kind === 'build'))) pending.push(edge.pkg);
		}

		return seen;
	};
	const buildRoots = nodes
		.get(root)!
		.deps.filter((e) => e.dep_kinds.some((k) => k.kind === 'build'))
		.map((e) => e.pkg);

	return !visit([root], true).has(parser[0].id) && visit(buildRoots, false).has(parser[0].id);
}
