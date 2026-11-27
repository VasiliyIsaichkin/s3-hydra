import { parse, type SFCBlock } from '@vue/compiler-sfc';

import { alignAssignments } from './formatter.assignments';
import { addPugSpacing } from './formatter.pug';

/** @description Выбирает правила содержимого блока; внешние файлы и неизвестные языки сохраняются. */
function formatBlockContent(block: SFCBlock, content: string, filepath: string, formatScript: (source: string, filepath: string) => string): string {
	switch (block.type) {
		case 'script':
			if (block.src || (block.lang && !['js', 'ts', 'jsx', 'tsx'].includes(block.lang))) return content;

			const scriptPath = `${filepath}.${block.lang === 'tsx' || block.lang === 'jsx' ? 'tsx' : 'ts'}`;

			return alignAssignments(formatScript(content, scriptPath), scriptPath);

		case 'template':
			return !block.src && block.lang === 'pug' ? addPugSpacing(content) : content;

		default:
			return content;
	}
}

/** @description Применяет общие правила к содержимому Vue-блоков после штатного форматирования SFC. */
export function formatVueBlocks(source: string, filepath: string, formatScript: (source: string, filepath: string) => string): string {
	const { descriptor, errors } = parse(source, { filename: filepath });

	if (errors.length > 0) throw new Error(`Не удалось разобрать ${filepath}: ${errors.map(String).join('; ')}`);

	const blocks = [descriptor.template, descriptor.script, descriptor.scriptSetup, ...descriptor.styles, ...descriptor.customBlocks]
		.filter((block): block is SFCBlock => block !== null)
		.sort((left, right) => left.loc.start.offset - right.loc.start.offset);
	const edits: { start: number; end: number; text: string }[] = [];

	for (const [index, block] of blocks.entries()) {
		const original = source.slice(block.loc.start.offset, block.loc.end.offset);
		const content = formatBlockContent(block, original, filepath, formatScript);

		if (content !== original) edits.push({ start: block.loc.start.offset, end: block.loc.end.offset, text: content });

		const next = blocks[index + 1];
		const end = block.loc.end.offset;

		if (!next || !source.startsWith(`</${block.type}`, end)) continue;

		const close = source.indexOf('>', end) + 1;
		const nextTag = source.lastIndexOf(`<${next.type}`, next.loc.start.offset);
		const between = source.slice(close, nextTag);

		if (nextTag >= close && /^\s*$/u.test(between) && between !== '\n\n') edits.push({ start: close, end: nextTag, text: '\n\n' });
	}

	let output = source;

	for (const edit of edits.sort((left, right) => right.start - left.start)) output = `${output.slice(0, edit.start)}${edit.text}${output.slice(edit.end)}`;

	return output;
}
