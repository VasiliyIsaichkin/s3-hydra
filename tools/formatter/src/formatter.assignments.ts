import ts from 'typescript';

/** @description Выравнивает соседние однострочные объявления и присваивания, подтверждённые TypeScript AST. */
export function alignAssignments(source: string, filepath: string): string {
	const file = ts.createSourceFile(filepath, source, ts.ScriptTarget.Latest, true, filepath.endsWith('.tsx') ? ts.ScriptKind.TSX : ts.ScriptKind.TS);
	const candidates = new Map<number, { column: number; indentation: string; kind: 'declaration' | 'assignment' }>();

	/** @description Находит именно операторы =, исключая сравнения, свойства объектов и многострочные выражения. */
	function visit(node: ts.Node): void {
		ts.forEachChild(node, visit);

		let target: ts.Node | undefined;
		let kind: 'declaration' | 'assignment' = 'assignment';

		switch (node.kind) {
			case ts.SyntaxKind.VariableStatement: {
				const statement = node as ts.VariableStatement;

				if (statement.declarationList.declarations.length !== 1) break;
				target = statement.declarationList.declarations[0];
				kind = 'declaration';
				break;
			}

			case ts.SyntaxKind.ExpressionStatement: {
				const statement = node as ts.ExpressionStatement;

				if (!ts.isBinaryExpression(statement.expression) || statement.expression.operatorToken.kind !== ts.SyntaxKind.EqualsToken) break;

				target = statement.expression;
				break;
			}
		}

		if (!target) return;

		const start = node.getStart(file);
		const first = file.getLineAndCharacterOfPosition(start);
		const last = file.getLineAndCharacterOfPosition(node.end);
		const lineStart = file.getPositionOfLineAndCharacter(first.line, 0);
		const indentation = source.slice(lineStart, start);
		const equals = target.getChildren(file).find((child) => child.kind === ts.SyntaxKind.EqualsToken);

		if (!equals || first.line !== last.line || indentation.trim()) return;

		candidates.set(first.line, { column: equals.getStart(file) - lineStart, indentation, kind });
	}

	visit(file);

	const lines = source.split('\n');
	const groups: number[][] = [];

	for (const [line, candidate] of [...candidates].sort(([left], [right]) => left - right)) {
		const group = groups.at(-1);
		const previousLine = group?.at(-1);
		const previous = previousLine === undefined ? undefined : candidates.get(previousLine);

		if (group && previousLine === line - 1 && previous?.indentation === candidate.indentation && previous.kind === candidate.kind) {
			group.push(line);
			continue;
		}

		groups.push([line]);
	}

	for (const group of groups) {
		if (group.length < 2) continue;

		const width = Math.max(...group.map((line) => lines[line]!.slice(0, candidates.get(line)!.column).trimEnd().length));

		for (const line of group) {
			const column = candidates.get(line)!.column;
			const prefix = lines[line]!.slice(0, column).trimEnd();
			lines[line] = `${prefix}${' '.repeat(width - prefix.length + 1)}${lines[line]!.slice(column)}`;
		}
	}

	return lines.join('\n');
}
