import ts from 'typescript';

/** @description Замена горизонтальных пробелов переносом строки около описания. */
interface DescriptionEdit {
	/** @description Конец заменяемого участка исходного текста. */
	readonly end: number;

	/** @description Перенос строки с отступом исходной строки. */
	readonly replacement: string;
}

/** @description Создаёт синтаксическое дерево с позициями комментариев для TypeScript или TSX. */
function parseSource(source: string, filepath: string): ts.SourceFile {
	return ts.createSourceFile(filepath, source, ts.ScriptTarget.Latest, true, filepath.endsWith('.tsx') ? ts.ScriptKind.TSX : ts.ScriptKind.TS);
}

/** @description Находит настоящие JSDoc перед узлом, исключая текст строк, шаблонов и JSX. */
function descriptionsBefore(node: ts.Node, file: ts.SourceFile): readonly ts.CommentRange[] {
	if (ts.isJsxText(node)) return [];

	const ranges = [
		...(ts.getLeadingCommentRanges(file.text, node.getFullStart()) ?? []),
		...(ts.getTrailingCommentRanges(file.text, node.getFullStart()) ?? []),
	];

	return ranges.filter(
		(range) =>
			range.end <= node.getStart(file) &&
			range.kind === ts.SyntaxKind.MultiLineCommentTrivia &&
			/^\/\*\*\s+@description\b/u.test(file.text.slice(range.pos, range.end)),
	);
}

/** @description Применяет замены с конца текста, сохраняя позиции остальных изменений. */
function applyDescriptionEdits(source: string, edits: ReadonlyMap<number, DescriptionEdit>): string {
	let output = source;

	for (const [start, edit] of [...edits].sort(([left], [right]) => right - left))
		output = `${output.slice(0, start)}${edit.replacement}${output.slice(edit.end)}`;

	return output;
}

/** @description Проверяет, что перед первым описанием находится открывающая фигурная скобка его синтаксического контейнера. */
function startsBlock(node: ts.Node, file: ts.SourceFile, end: number): boolean {
	if (file.text[end - 1] !== '{') return false;

	for (let container: ts.Node | undefined = node; container; container = container.parent)
		if (container.getChildren(file).some((child) => child.kind === ts.SyntaxKind.OpenBraceToken && child.end === end)) return true;

	return false;
}

/** @description Выносит JSDoc на отдельную строку перед объявлением, сохраняя смысл выражений с ограниченным переносом. */
export function splitDescriptionComments(source: string, filepath: string): string {
	const file = parseSource(source, filepath);
	const edits = new Map<number, DescriptionEdit>();

	/** @description Обходит реальные синтаксические узлы и отделяет только принадлежащие им описания. */
	function visit(node: ts.Node): void {
		for (const range of descriptionsBefore(node, file)) {
			const lineStart = source.lastIndexOf('\n', range.pos - 1) + 1;
			const newline = source.indexOf('\n', range.end);
			const lineEnd = newline < 0 ? source.length : newline;
			const indent = /^[\t ]*/u.exec(source.slice(lineStart))?.[0] ?? '';
			const parent = node.parent;

			if (parent && (ts.isReturnStatement(parent) || ts.isThrowStatement(parent) || ts.isYieldExpression(parent)) && parent.expression === node)
				throw new Error(
					`Описание выражения после return, throw или yield требует скобок: ${filepath}:${file.getLineAndCharacterOfPosition(range.pos).line + 1}`,
				);

			if (source.slice(lineStart, range.pos).trim()) {
				let start = range.pos;

				while (start > lineStart && /[\t ]/u.test(source[start - 1] ?? '')) start--;
				edits.set(start, { end: range.pos, replacement: `\n${indent}` });
			}

			if (source.slice(range.end, lineEnd).trim()) {
				let end = range.end;

				while (end < lineEnd && /[\t ]/u.test(source[end] ?? '')) end++;
				edits.set(range.end, { end, replacement: `\n${indent}` });
			}
		}

		ts.forEachChild(node, visit);
	}

	visit(file);

	return applyDescriptionEdits(source, edits);
}

/** @description Отделяет описания и группы примечаний пустой строкой, кроме начала фигурного блока. */
export function addDescriptionSpacing(source: string, filepath: string): string {
	const file = parseSource(source, filepath);
	const edits = new Map<number, DescriptionEdit>();

	/** @description Находит описания реальных узлов и сохраняет связанные с ними примечания одной группой. */
	function visit(node: ts.Node): void {
		const leading = ts.getLeadingCommentRanges(source, node.getFullStart()) ?? [];

		for (const range of descriptionsBefore(node, file)) {
			let start = range.pos;

			for (const previous of [...leading].reverse()) {
				if (previous.end > start) continue;

				const between = source.slice(previous.end, start);
				const previousLine = source.lastIndexOf('\n', previous.pos - 1) + 1;

				if (
					between.trim() ||
					/\n[\t \r]*\n/u.test(between) ||
					source.slice(previousLine, previous.pos).trim() ||
					/^\/\*\*\s+@description\b/u.test(source.slice(previous.pos, previous.end))
				)
					break;

				start = previous.pos;
			}

			const lineStart = source.lastIndexOf('\n', start - 1) + 1;
			const before = source.slice(0, lineStart);
			const contentEnd = before.trimEnd().length;

			if (startsBlock(node, file, contentEnd)) {
				if (source.slice(contentEnd, lineStart) !== '\n') edits.set(contentEnd, { end: lineStart, replacement: '\n' });
				continue;
			}

			if (before.trim() && !/\n[\t \r]*\n$/u.test(before)) edits.set(lineStart, { end: lineStart, replacement: '\n' });
		}

		ts.forEachChild(node, visit);
	}

	visit(file);

	return applyDescriptionEdits(source, edits);
}
