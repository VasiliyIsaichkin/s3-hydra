import { readdir, readFile, writeFile } from 'node:fs/promises';
import { extname, isAbsolute, join, relative, resolve } from 'node:path';

import { formatText } from './formatter.text';

const supportedExtensions = new Set(['.json', '.ts', '.tsx', '.vue', '.html', '.css', '.pug']);
const ignoredDirectories = new Set([
	'.local',
	'target',
	'.fallow',
	'.git',
	'artifacts',
	'coverage',
	'dist',
	'generated',
	'graphify-out',
	'migrations',
	'node_modules',
	'secrets',
]);
const workspaceRoot = resolve(import.meta.dir, '../../..');

/** @description Нормализует CRLF и CR в единый LF перед форматированием. */
function normalizeLineEndings(value: string): string {
	return value.replaceAll('\r\n', '\n').replaceAll('\r', '\n');
}

/** @description Разрешает входные пути и рекурсивно собирает JSON, TS и TSX, пропуская каталоги coverage, dist и node_modules. */
export async function collectFormatFiles(paths: readonly string[]): Promise<readonly string[]> {
	const files: string[] = [];

	/** @description Рекурсивно обходит читаемый каталог; путь с поддерживаемым расширением добавляет и при ошибке readdir. */
	async function visit(input: string): Promise<void> {
		const path = resolve(input);
		const workspacePath = relative(workspaceRoot, path).replaceAll('\\', '/').toLowerCase();

		if (isAbsolute(workspacePath) || workspacePath === '..' || workspacePath.startsWith('../')) throw new Error('formatter_path_outside_workspace');
		if (workspacePath === 'docs' || workspacePath.startsWith('docs/') || workspacePath === 'checks/s3s' || workspacePath.startsWith('checks/s3s/')) return;

		if (path.split(/[\\/]/u).some((part) => ignoredDirectories.has(part))) return;

		const entries = await readdir(path, { withFileTypes: true }).catch(() => undefined);

		if (entries === undefined) {
			if (supportedExtensions.has(extname(path).toLowerCase())) files.push(path);

			return;
		}

		for (const entry of entries) {
			if (!entry.isFile() && !entry.isDirectory()) continue;
			if (entry.isDirectory() && ignoredDirectories.has(entry.name)) continue;

			const child = join(path, entry.name);

			if (entry.isDirectory()) {
				await visit(child);
				continue;
			}

			if (supportedExtensions.has(extname(entry.name).toLowerCase())) files.push(child);
		}
	}

	for (const path of paths) await visit(path);

	return files.sort();
}

/** @description Форматирует выбранные файлы, при необходимости записывает результат и возвращает список отличий. */
export async function formatFiles(paths: readonly string[], write: boolean): Promise<readonly string[]> {
	const changed: string[] = [];

	for (const filepath of await collectFormatFiles(paths)) {
		const source = await readFile(filepath, 'utf8');
		const formatted = await formatText(normalizeLineEndings(source), { filepath });

		if (source === formatted) continue;

		changed.push(filepath);

		if (write) await writeFile(filepath, formatted, 'utf8');
	}

	return changed;
}
