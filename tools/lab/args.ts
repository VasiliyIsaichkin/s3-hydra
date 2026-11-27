export type Arguments = {
	command      : 'doctor' | 'up' | 'test' | 'report' | 'down' | 'cleanup';
	profile?     : 'smoke' | 'site' | 'providers' | 'pg-ha' | 'geo';
	stage        : 'P01' | 'P02' | 'P03' | 'P04' | 'P05' | 'P06' | 'P07' | 'P08' | 'P09' | 'P10' | 'P11' | 'P12' | 'P13' | 'P14' | 'P15' | 'P16';
	fixture?     : 's3mock' | 'minio';
	instances?   : 1 | 2 | 4;
	suite?       : 'acceptance';
	seed         : number;
	seedProvided : boolean;
	runId?       : string;
	apply        : boolean;
	ownedOnly    : boolean;
};

export function parseArgs(args: string[]): Arguments {
	if (args[0] === '--') args = args.slice(1);

	const command = args[0];

	if (!['doctor', 'up', 'test', 'report', 'down', 'cleanup'].includes(command)) throw new Error('command_unavailable');

	const options = new Map<string, string>();

	let apply = false,
		ownedOnly = false;

	for (let index = 1; index < args.length; index++) {
		const option = args[index];

		if (option === '--apply') {
			apply = true;
			continue;
		}

		if (option === '--owned-only') {
			ownedOnly = true;
			continue;
		}

		if (
			!['--profile', '--stage', '--seed', '--run-id', '--fixture', '--suite', '--instances'].includes(option) ||
			options.has(option) ||
			!args[index + 1] ||
			args[index + 1].startsWith('--')
		)
			throw new Error('argument_invalid');

		options.set(option, args[++index]);
	}

	const stage = options.get('--stage') ?? 'P01';
	const fixture = options.get('--fixture');
	const peerStage = ['P11', 'P12', 'P13', 'P14', 'P15', 'P16'].includes(stage);

	if (fixture && !['s3mock', 'minio'].includes(fixture)) throw new Error('fixture_unavailable');
	if (!peerStage && !['P01', 'P02', 'P03', 'P04', 'P05', 'P06', 'P07', 'P08', 'P09', 'P10'].includes(stage)) throw new Error('stage_unavailable');

	const profile = options.get('--profile');
	const suite = options.get('--suite');

	if (
		suite &&
		(suite !== 'acceptance' ||
			command !== 'test' ||
			(!peerStage && !['P08', 'P09', 'P10'].includes(stage)) ||
			profile !== (peerStage ? 'geo' : 'site') ||
			options.has('--run-id') ||
			(fixture && fixture !== 'minio'))
	)
		throw new Error('acceptance_scope_invalid');

	if (['P14', 'P15', 'P16'].includes(stage) && command === 'test' && !suite) throw new Error('acceptance_scope_invalid');
	if (peerStage && ['up', 'test'].includes(command) && profile !== 'geo') throw new Error(stage + '_requires_geo');

	if (
		profile &&
		profile !== 'smoke' &&
		profile !== 'site' &&
		!(profile === 'geo' && peerStage) &&
		!(profile === 'providers' && command === 'test' && stage === 'P04') &&
		!(profile === 'pg-ha' && stage === 'P10' && ['up', 'test'].includes(command))
	)
		throw new Error('profile_unavailable');

	const instances = options.get('--instances');

	if (instances !== undefined && (!['1', '2', '4'].includes(instances) || command !== 'up' || profile !== 'site' || suite))
		throw new Error('instances_scope_invalid');

	const seed = Number(options.get('--seed') ?? '42');

	if (!Number.isSafeInteger(seed)) throw new Error('seed_invalid');
	if (apply && (command !== 'cleanup' || !ownedOnly)) throw new Error('owned_only_required');
	return {
		command   : command as Arguments['command'],
		profile   : profile as Arguments['profile'],
		stage     : stage as Arguments['stage'],
		fixture   : fixture as Arguments['fixture'],
		instances : instances === undefined ? undefined : (Number(instances) as Arguments['instances']),
		suite     : suite as Arguments['suite'],
		seed,
		seedProvided : options.has('--seed'),
		runId        : options.get('--run-id'),
		apply,
		ownedOnly,
	};
}
