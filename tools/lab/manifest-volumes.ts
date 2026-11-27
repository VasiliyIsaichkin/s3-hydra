import type { Manifest } from './model';

export function manifestVolumesValid(m: Manifest, roles: readonly string[]) {
	if (m.schemaVersion !== 3) return JSON.stringify(m.volumes) === JSON.stringify(roles.map((role) => ({ role, name: `${m.project}-${role}` })));
	if (
		m.profile !== 'geo' ||
		m.volumes.length > 134 ||
		new Set(m.volumes.map((v) => v.role)).size !== m.volumes.length ||
		new Set(m.volumes.map((v) => v.name)).size !== m.volumes.length
	)
		return false;

	const current = m.volumes.filter((v) => !v.role.startsWith('retired-'));

	if (current.length !== roles.length || current.some((v) => !roles.includes(v.role))) return false;
	for (const v of m.volumes.filter((v) => v.role.startsWith('retired-'))) if (!/^retired-(pg|site-two-pg)-([1-9][0-9]?)$/.test(v.role)) return false;
	for (const role of roles) {
		const previous = m.volumes
			.filter((v) => v.role.startsWith(`retired-${role}-`))
			.map((v) => ({ ...v, generation: Number(v.role.slice(`retired-${role}-`.length)) }))
			.sort((a, b) => a.generation - b.generation);

		let name = `${m.project}-${role}`;

		for (const old of previous) {
			if (!['pg', 'site-two-pg'].includes(role) || old.generation > 64 || old.name !== name) return false;
			name = `${m.project}-${role}-g${old.generation}`;
		}

		if (current.find((v) => v.role === role)?.name !== name) return false;
	}

	return true;
}
