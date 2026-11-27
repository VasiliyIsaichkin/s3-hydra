import { plugin as pugPlugin } from '@prettier/plugin-pug';
import type { ParserOptions, Plugin } from 'prettier';

type PugAst = typeof pugPlugin extends Plugin<infer Ast> ? Ast : never;

interface Sibling {
	readonly kind    : 'tag' | 'text' | 'other';
	readonly literal : boolean;
}

interface SiblingGroup {
	readonly literal : boolean;
	previous?        : Sibling;
	commentLine?     : number;
}

function siblingKind(type: string): Sibling['kind'] {
	switch (type) {
		case 'tag':
		case 'class':
		case 'id':
			return 'tag';

		case 'text':
			return 'text';

		default:
			return 'other';
	}
}

function needsSpacing(group: SiblingGroup, kind: Sibling['kind'], boundary: number, lines: readonly string[]): boolean {
	return !group.literal && group.previous?.kind === 'tag' && kind === 'tag' && boundary > 0 && Boolean(lines[boundary - 1]?.trim());
}

/** @description Находит границы соседних элементов, учитывая уровни вложенности, ведущие комментарии и буквальный текст Pug. */
function siblingBreaks(tokens: PugAst['tokens'], lines: readonly string[], lineOffset: number): ReadonlySet<number> {
	const breaks = new Set<number>();
	const groups: SiblingGroup[] = [{ literal: false }];

	let atStart = true;
	let pipeless = false;

	for (const token of tokens) {
		if (pipeless && token.type !== 'end-pipeless-text') continue;

		const group = groups.at(-1);

		if (!group) continue;

		switch (token.type) {
			case 'start-pipeless-text':
				pipeless = true;
				continue;

			case 'end-pipeless-text':
				pipeless = false;
				continue;

			case 'indent':
				groups.push({ literal: group.literal || group.previous?.literal === true });
				atStart = true;
				continue;

			case 'outdent':
				if (groups.length > 1) groups.pop();
				atStart = true;
				continue;

			case 'newline':
				atStart = true;
				continue;

			case 'eos':
				continue;
		}

		if (!atStart) continue;

		atStart = false;

		const line = token.loc.start.line + lineOffset - 1;

		switch (token.type) {
			case 'comment':
				group.commentLine ??= line;
				continue;
		}

		const kind = siblingKind(token.type);
		const boundary = group.commentLine ?? line;

		if (needsSpacing(group, kind, boundary, lines)) breaks.add(boundary);

		group.previous = { kind, literal: token.type === 'tag' && ['pre', 'script', 'style', 'textarea'].includes(token.val) };
		delete group.commentLine;
	}

	return breaks;
}

/** @description Разделяет соседние Pug-элементы по токенам штатного парсера, сохраняя текстовые связки, атрибуты и буквальное содержимое. */
export function addPugSpacing(source: string): string {
	if (!source.trim()) return source;

	const parser = pugPlugin.parsers?.pug;

	if (!parser) throw new Error('Pug parser is unavailable');

	const parsed = parser.parse(source, {} as ParserOptions);

	if (parsed instanceof Promise) throw new Error('Pug spacing requires a synchronous parser');

	const leading = /^\s*\n/u.exec(source)?.[0] ?? '';
	const lineOffset = leading.split('\n').length - 1;
	const newline = source.includes('\r\n') ? '\r\n' : '\n';
	const lines = source.split('\n');
	const breaks = siblingBreaks(parsed.tokens, lines, lineOffset);

	return lines.map((line, index) => (breaks.has(index) ? `${newline}${line}` : line)).join('\n');
}
