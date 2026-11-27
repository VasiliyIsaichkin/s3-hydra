import ts from 'typescript';

/** @description Возвращает начало аргумента вместе с собственным описанием. */
function argumentStart(node: ts.Node, file: ts.SourceFile): number {
	return ts.getLeadingCommentRanges(file.text, node.pos)?.[0]?.pos ?? node.getStart(file);
}

/** @description Проверяет наличие описанного callback в вызове с первым аргументом на строке открывающей скобки. */
function needsCallIndent(node: ts.CallExpression, file: ts.SourceFile): boolean {
	const first = node.arguments[0];
	const open = node.getChildren(file).find((child) => child.kind === ts.SyntaxKind.OpenParenToken);

	if (!first || !open || file.getLineAndCharacterOfPosition(open.end).line !== file.getLineAndCharacterOfPosition(first.getStart(file)).line) return false;
	return node.arguments.some(
		(argument) =>
			(ts.isArrowFunction(argument) || ts.isFunctionExpression(argument)) &&
			(ts.getLeadingCommentRanges(file.text, argument.pos) ?? []).some((range) =>
				/^\/\*\*\s+@description\b/u.test(file.text.slice(range.pos, range.end)),
			),
	);
}

/** @description Находит отступы синтаксических строк аргумента, исключая содержимое строк, шаблонов, JSX и многострочных комментариев. */
function syntaxLines(node: ts.Node, file: ts.SourceFile): ReadonlySet<number> {
	const positions = new Set<number>();

	/** @description Регистрирует строку только при отсутствии кода перед её первым токеном или комментарием. */
	function add(position: number): void {
		const start = file.text.lastIndexOf('\n', position - 1) + 1;

		if (!file.text.slice(start, position).trim()) positions.add(start);
	}

	/** @description Обходит токены и первые строки комментариев без редактирования их внутреннего текста. */
	function visit(current: ts.Node): void {
		if (ts.isJSDoc(current) || ts.isJsxText(current)) return;

		const children = current.getChildren(file);

		for (const child of children) visit(child);

		if (children.length) return;
		if (current.kind === ts.SyntaxKind.SyntaxList) return;
		add(current.getStart(file));

		for (const range of ts.getLeadingCommentRanges(file.text, current.pos) ?? []) add(range.pos);
	}

	visit(node);

	return positions;
}

/** @description Раскрывает аргументы одного вызова с обычными отступами, сохраняя токены и текст литералов. */
function indentCall(call: ts.CallExpression, file: ts.SourceFile): string {
	const source = file.text;
	const callLine = source.lastIndexOf('\n', call.getStart(file) - 1) + 1;
	const indent = /^[\t ]*/u.exec(source.slice(callLine))?.[0] ?? '';
	const edits = new Map<
		number,
		{
			/** @description Конец заменяемого пробельного участка. */
			end: number;

			/** @description Новый отступ или перенос строки. */
			text: string;
		}
	>();

	/** @description Меняет только пробелы перед границей аргумента или закрывающей скобкой. */
	function breakBefore(position: number, prefix: string): number {
		let start = position;

		while (start > 0 && /\s/u.test(source[start - 1] ?? '')) start--;
		edits.set(start, { end: position, text: `\n${prefix}` });

		return start;
	}

	for (const argument of call.arguments) {
		const start = argumentStart(argument, file);
		const boundary = breakBefore(start, `${indent}\t`);
		const codeStart = argument.getStart(file);
		const codeLine = source.lastIndexOf('\n', codeStart - 1) + 1;
		const prefix = source.slice(codeLine, codeStart);
		const currentIndent = prefix.trim() ? indent : prefix;
		const extra = `${indent}\t`.slice(currentIndent.length);

		for (const line of syntaxLines(argument, file)) {
			if (line >= boundary && line <= start) continue;
			edits.set(line, { end: line, text: extra });
		}
	}

	const close = call.getChildren(file).findLast((child) => child.kind === ts.SyntaxKind.CloseParenToken);

	if (close) breakBefore(close.getStart(file), indent);

	let output = source;

	for (const [start, edit] of [...edits].sort(([left], [right]) => right - left)) output = `${output.slice(0, start)}${edit.text}${output.slice(edit.end)}`;
	return output;
}

/** @description Исправляет специальную раскладку тестовых вызовов от вложенных к внешним, не затрагивая обычные аргументы без описания. */
export function indentDescriptionCalls(source: string, filepath: string): string {
	let output = source;

	while (true) {
		const file = ts.createSourceFile(filepath, output, ts.ScriptTarget.Latest, true, filepath.endsWith('.tsx') ? ts.ScriptKind.TSX : ts.ScriptKind.TS);
		const calls: ts.CallExpression[] = [];

		/** @description Собирает вызовы после их потомков для согласованного отступа вложенных callback. */
		function visit(node: ts.Node): void {
			ts.forEachChild(node, visit);

			if (ts.isCallExpression(node) && needsCallIndent(node, file)) calls.push(node);
		}

		visit(file);

		const call = calls[0];

		if (!call) return output;
		output = indentCall(call, file);
	}
}
