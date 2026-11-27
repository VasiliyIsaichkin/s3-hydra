import { expect, test } from 'bun:test';

import { acceptedOperationPath, previewPlanProblem, recoveryResolution } from '../src/views/recovery-contract';

const bucketOne = '00000000-0000-0000-0000-000000000001';
const bucketTwo = '00000000-0000-0000-0000-000000000002';
const sourceOne = '00000000-0000-0000-0000-000000000011';
const sourceTwo = '00000000-0000-0000-0000-000000000012';
const candidate = '00000000-0000-0000-0000-000000000021';

test('passes the exact Base64 key returned by the conflict page', () => {
	const conflict = {
		bucketId                 : bucketOne,
		keyBase64                : 'AP/+/Q==',
		keyDisplay               : '�',
		selectedCandidateId      : null,
		lossConfirmationRequired : true,
		candidates               : [{ id: candidate, sourceId: sourceOne, bytes: '9007199254740993', deleteMarker: false, nativeLastModifiedUs: null }],
	};

	expect(recoveryResolution(conflict, candidate, 'ревизия', 'Выбрана копия')).toEqual({
		previewRevision : 'ревизия',
		bucketId        : bucketOne,
		keyBase64       : 'AP/+/Q==',
		candidateId     : candidate,
		reason          : 'Выбрана копия',
	});

	expect(recoveryResolution(conflict, sourceTwo, 'ревизия', 'Выбрана копия')).toBeNull();
});

test('requires the full bucket and source set with each source assigned to only one bucket', () => {
	const first = { bucketId: bucketOne, policy: 'manual' as const, importHistory: false, sourceOrder: [sourceTwo, sourceOne] };
	const second = { bucketId: bucketTwo, policy: 'manual' as const, importHistory: false, sourceOrder: [sourceTwo] };
	const bucketIds = [bucketOne, bucketTwo];
	const required = new Map([
		[bucketOne, [sourceOne]],
		[bucketTwo, []],
	]);

	expect(previewPlanProblem(bucketIds, required, [first])).toBe('bucketSet');
	expect(previewPlanProblem(bucketIds, required, [{ ...first, sourceOrder: [sourceTwo] }, second])).toBe('bindingMissing');
	expect(previewPlanProblem(bucketIds, required, [first, second])).toBe('sourceDuplicate');
	expect(previewPlanProblem(bucketIds, required, [{ ...first, sourceOrder: [sourceOne] }, second])).toBeNull();
});

test('navigates only to the accepted operation identified by the API', () => {
	const location = '/operations/' + candidate;

	expect(acceptedOperationPath(location, candidate)).toBe('/operations/' + candidate);
	expect(acceptedOperationPath(null, candidate)).toBeNull();
	expect(acceptedOperationPath('https://invalid.example' + location, candidate)).toBeNull();
	expect(acceptedOperationPath(location, sourceOne)).toBeNull();
});
