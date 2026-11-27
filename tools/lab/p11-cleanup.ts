import { owner, type Manifest } from './model';
import { docker } from './system';

/** Read-only check also catches transient PKI helpers outside the manifest. */
export async function peerCleanupAbsent(m: Manifest) {
	const filters = ['--filter', `label=s3-hydra.lab.owner=${owner}`, '--filter', `label=s3-hydra.lab.run=${m.runId}`];
	const output = await Promise.all([
		docker(['ps', '-a', '--format', '{{.Names}}', ...filters]),
		docker(['volume', 'ls', '--format', '{{.Name}}', ...filters]),
		docker(['network', 'ls', '--format', '{{.Name}}', ...filters]),
	]);

	return output.every((value) => value.trim() === '');
}
