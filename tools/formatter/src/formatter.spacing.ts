import ts from 'typescript';

/** @description Проверяет управляющие конструкции, отделяемые от предшествующей обычной работы. */
function isControlStatement(node: ts.Node): boolean {
	return (
		ts.isIfStatement(node) ||
		ts.isForStatement(node) ||
		ts.isForInStatement(node) ||
		ts.isForOfStatement(node) ||
		ts.isWhileStatement(node) ||
		ts.isDoStatement(node) ||
		ts.isSwitchStatement(node) ||
		ts.isTryStatement(node)
	);
}

/** @description Определяет, занимает ли сам оператор несколько строк, не включая ведущие комментарии. */
function isMultiline(node: ts.Node, file: ts.SourceFile): boolean {
	return file.getLineAndCharacterOfPosition(node.getStart(file)).line !== file.getLineAndCharacterOfPosition(node.end).line;
}

/** @description Сохраняет компактными цепочки однострочных проверок и ранних выходов. */
function isCompactControl(node: ts.Node, file: ts.SourceFile): boolean {
	return (isControlStatement(node) || ts.isReturnStatement(node) || ts.isThrowStatement(node)) && !isMultiline(node, file);
}

/** @description Отличает группу присваиваний от следующего самостоятельного вызова, включая await и void. */
function assignmentBeforeCall(previous: ts.Statement, next: ts.Statement): boolean {
	if (!ts.isExpressionStatement(next)) return false;

	let expression = next.expression;

	while (ts.isAwaitExpression(expression) || ts.isVoidExpression(expression) || ts.isParenthesizedExpression(expression)) expression = expression.expression;

	if (!ts.isCallExpression(expression)) return false;
	if (ts.isVariableStatement(previous)) return true;
	if (!ts.isExpressionStatement(previous) || !ts.isBinaryExpression(previous.expression)) return false;

	const operator = previous.expression.operatorToken.kind;

	return operator >= ts.SyntaxKind.FirstAssignment && operator <= ts.SyntaxKind.LastAssignment;
}

/** @description Отделяет следующее действие после тернарного инициализатора длиной больше двух строк. */
function hasLongConditional(statement: ts.Statement, file: ts.SourceFile): boolean {
	if (!ts.isVariableStatement(statement)) return false;

	return statement.declarationList.declarations.some((declaration) => {
		let expression = declaration.initializer;

		while (expression && ts.isParenthesizedExpression(expression)) expression = expression.expression;

		return Boolean(
			expression &&
			ts.isConditionalExpression(expression) &&
			file.getLineAndCharacterOfPosition(expression.end).line - file.getLineAndCharacterOfPosition(expression.getStart(file)).line > 1,
		);
	});
}

/** @description Выбирает разделитель между соседними операторами, сохраняя группы объявлений одного вида. */
function needsSpacing(previous: ts.Statement, next: ts.Statement, file: ts.SourceFile): boolean {
	if (ts.isFunctionDeclaration(previous) || ts.isFunctionDeclaration(next)) return true;
	if (assignmentBeforeCall(previous, next)) return true;
	if (hasLongConditional(previous, file)) return true;

	if (ts.isVariableStatement(next))
		return (
			!ts.isVariableStatement(previous) ||
			(previous.declarationList.flags & ts.NodeFlags.BlockScoped) !== (next.declarationList.flags & ts.NodeFlags.BlockScoped)
		);

	if (ts.isImportDeclaration(previous) && ts.isImportDeclaration(next)) return false;
	if (ts.isIfStatement(previous) && previous.elseStatement) return true;
	if (isControlStatement(next) || ts.isReturnStatement(next) || ts.isThrowStatement(next)) return !isCompactControl(previous, file);

	return isMultiline(previous, file) || (ts.isExpressionStatement(next) && isMultiline(next, file));
}

/** @description Добавляет вертикальные отступы по соседним AST-операторам, не затрагивая содержимое выражений и комментариев. */
export function addSpacing(source: string, filepath: string): string {
	const file = ts.createSourceFile(filepath, source, ts.ScriptTarget.Latest, true, filepath.endsWith('.tsx') ? ts.ScriptKind.TSX : ts.ScriptKind.TS);
	const breaks = new Set<number>();

	/** @description Отмечает границу после оператора и его trailing-комментария, перед всей группой комментариев следующего оператора. */
	function separate(previous: ts.Node, next: ts.Node): void {
		const trailing = ts.getTrailingCommentRanges(source, previous.end) ?? [];
		const end = trailing.at(-1)?.end ?? previous.end;
		const newline = source.indexOf('\n', end);

		if (newline < 0 || newline >= next.getStart(file)) return;

		const position = newline + 1;

		if (!/^[\t \r]*\n/u.test(source.slice(position))) breaks.add(position);
	}

	/** @description Обходит списки операторов, включая колбэки и ветви switch; fallthrough-метки остаются вместе. */
	function visit(node: ts.Node): void {
		ts.forEachChild(node, visit);

		switch (node.kind) {
			case ts.SyntaxKind.SourceFile:
			case ts.SyntaxKind.Block:
			case ts.SyntaxKind.ModuleBlock:
			case ts.SyntaxKind.CaseClause:
			case ts.SyntaxKind.DefaultClause: {
				const { statements } = node as ts.SourceFile | ts.Block | ts.ModuleBlock | ts.CaseClause | ts.DefaultClause;

				for (let index = 1; index < statements.length; index += 1) {
					const previous = statements[index - 1];
					const next = statements[index];

					if (previous && next && needsSpacing(previous, next, file)) separate(previous, next);
				}

				return;
			}

			case ts.SyntaxKind.SwitchStatement: {
				const { clauses } = (node as ts.SwitchStatement).caseBlock;

				for (let index = 1; index < clauses.length; index += 1) {
					const previous = clauses[index - 1];
					const next = clauses[index];

					if (previous && next && previous.statements.length > 0) separate(previous, next);
				}

				return;
			}
		}
	}

	visit(file);

	let result = source;

	for (const position of [...breaks].sort((left, right) => right - left)) result = `${result.slice(0, position)}\n${result.slice(position)}`;

	return result;
}
