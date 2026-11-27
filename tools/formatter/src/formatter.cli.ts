import { relative } from 'node:path';

import { formatFiles } from '@s3-hydra/formatter';

const arguments_ = process.argv.slice(2);
const write = arguments_.includes('--write');
const paths = arguments_.filter((argument) => argument !== '--write');

if (paths.length === 0) throw new TypeError('At least one path is required');

const changed = await formatFiles(paths, write);

for (const filepath of changed) console.log(relative(process.cwd(), filepath));

if (!write && changed.length > 0) process.exitCode = 1;
