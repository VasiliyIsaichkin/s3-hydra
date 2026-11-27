import type { components } from '../../generated/management';

type Schemas = components['schemas'];
export type PreviewBucket = Schemas['S3RecoveryPreviewRequest']['buckets'][number];

export function isRecoveryId(id: string): boolean {
	return /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(id) && id !== '00000000-0000-0000-0000-000000000000';
}

export function acceptedOperationPath(location: string | null, id: string): string | null {
	return isRecoveryId(id) && location === '/operations/' + id ? location : null;
}

export function validReason(reason: string, utf8 = false): boolean {
	const amount = utf8 ? new TextEncoder().encode(reason).length : [...reason].length;

	return reason.trim().length > 0 && amount <= 1024;
}

export function validPeerEndpoint(endpoint: string): boolean {
	if (!endpoint.startsWith('https://') || endpoint.includes('?') || endpoint.includes('#') || endpoint.length > 2048) return false;
	try {
		const url = new URL(endpoint);

		return Boolean(url.hostname) && !url.username && !url.password && url.pathname === '/';
	} catch {
		return false;
	}
}

export function previewPlanProblem(
	bucketIds       : string[],
	requiredSources : ReadonlyMap<string, readonly string[]>,
	buckets         : readonly PreviewBucket[],
): 'bucketSet' | 'sourceOrder' | 'bindingMissing' | 'sourceDuplicate' | null {
	const expected = new Set(bucketIds);

	if (expected.size < 1 || expected.size > 64) return 'bucketSet';

	const seen = new Set<string>();

	for (const bucket of buckets) {
		if (!expected.delete(bucket.bucketId)) return 'bucketSet';

		const order = bucket.sourceOrder;

		if (!order.length || order.length > 32 || order.some((id) => !isRecoveryId(id))) return 'sourceOrder';
		if (requiredSources.get(bucket.bucketId)?.some((id) => !order.includes(id))) return 'bindingMissing';
		for (const id of order) {
			const canonical = id.toLowerCase();

			if (seen.has(canonical)) return 'sourceDuplicate';
			seen.add(canonical);
		}
	}

	return expected.size ? 'bucketSet' : null;
}

export function recoveryResolution(
	conflict    : Schemas['S3RecoveryConflict'],
	candidateId : string,
	revision    : string,
	reason      : string,
): Schemas['S3RecoveryResolution'] | null {
	if (!conflict.candidates.some(({ id }) => id === candidateId) || !validReason(reason)) return null;
	return {
		previewRevision : revision,
		bucketId        : conflict.bucketId,
		keyBase64       : conflict.keyBase64,
		candidateId,
		reason: reason.trim(),
	};
}
