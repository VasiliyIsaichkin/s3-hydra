import { sampleResources } from './large-resources';
import { readManifest } from './system';

if (import.meta.main) {
	const manifest = await readManifest(process.argv[2]);
	const finish = await sampleResources(manifest);

	console.log(JSON.stringify(await finish()));
}
