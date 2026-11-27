import { type CaseResult, phaseStatus } from './acceptance-gate';

export type P13Registry = {
	schemaVersion  : number;
	stage          : string;
	seed           : number;
	required       : string[];
	proofs         : Record<string, string[]>;
	regression     : { stage: string; target: string; filter: string; required: string[] }[];
	peerRegression : { target: 's11_replication' | 's12_autonomy'; required: string[] }[];
};

export function p13Requirements(registry: P13Registry) {
	if (
		registry.schemaVersion !== 1 ||
		registry.stage !== 'P13' ||
		registry.required.length !== 69 ||
		new Set(registry.required).size !== 69 ||
		registry.regression.length !== 12
	)
		throw new Error('P13_registry_incomplete');

	if (!registry.proofs || Object.keys(registry.proofs).length !== registry.required.length) throw new Error('P13_proof_registry_incomplete');
	if (
		!Array.isArray(registry.peerRegression) ||
		registry.peerRegression.length !== 2 ||
		new Set(registry.peerRegression.map((v) => v.target)).size !== 2 ||
		registry.peerRegression.some((v) => !['s11_replication', 's12_autonomy'].includes(v.target) || !v.required.length)
	)
		throw new Error('P13_peer_regression_registry_incomplete');

	for (const id of registry.required)
		if (!registry.proofs[id]?.length || registry.proofs[id]!.some((v) => !v || v.startsWith('T13:'))) throw new Error('P13_proof_registry_invalid');

	return registry.required;
}

export function p13FinalResults(registry: P13Registry, evidence: CaseResult[]) {
	const mandatory = p13Requirements(registry);

	if (new Set(evidence.map((v) => v.id)).size !== evidence.length) throw new Error('P13_duplicate_evidence');

	const allowed = new Set(Object.values(registry.proofs).flat());
	const cases = mandatory.map((id) => ({
		id,
		pass    : registry.proofs[id]!.every((proof) => evidence.some((v) => v.id === proof && v.pass)),
		details : { proofs: registry.proofs[id], missing: registry.proofs[id]!.filter((proof) => !evidence.some((v) => v.id === proof && v.pass)) },
	}));
	const unregistered = evidence.filter((v) => !allowed.has(v.id));

	if (unregistered.length) throw new Error('P13_unregistered_evidence');
	return {
		cases,
		status: phaseStatus(
			mandatory,
			cases,
			cases.find((v) => v.id === 'T13:acceptance:cleanup')?.pass === true,
			cases.find((v) => v.id === 'T13:acceptance:source_stability')?.pass === true,
		),
	};
}
