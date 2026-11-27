import ts from 'typescript';

const propertyPattern = /^(\s*)((?:readonly\s+)?(?:['"][^'"]+['"]|[\w$-]+)\??)(\s*):(\s.*)$/;

/** @description Части строки свойства для выравнивания двоеточий. */
interface PropertyLine {
	/** @description Исходный отступ строки. */
	readonly indentation: string;

	/** @description Текст ключа свойства перед двоеточием. */
	readonly key: string;

	/** @description Текст строки после двоеточия. */
	readonly suffix: string;
}

/** @description Находит двоеточия свойств и параметров, которые можно безопасно выравнивать по TypeScript AST. */
function eligibleColonPositions(source: string, filepath: string): ReadonlySet<number> {
	const scriptKind = filepath.endsWith('.tsx') ? ts.ScriptKind.TSX : ts.ScriptKind.TS;
	const sourceFile = ts.createSourceFile(filepath, source, ts.ScriptTarget.Latest, true, scriptKind);
	const positions = new Set<number>();

	/** @description Обходит TypeScript AST и собирает позиции двоеточий у поддерживаемых свойств и параметров. */
	function visit(node: ts.Node): void {
		ts.forEachChild(node, visit);

		switch (node.kind) {
			case ts.SyntaxKind.PropertyAssignment:
			case ts.SyntaxKind.PropertyDeclaration:
			case ts.SyntaxKind.PropertySignature:
			case ts.SyntaxKind.Parameter: {
				const colon = node.getChildren(sourceFile).find((child) => child.kind === ts.SyntaxKind.ColonToken);

				if (colon === undefined) return;
				positions.add(colon.getStart(sourceFile));

				return;
			}
		}
	}

	visit(sourceFile);

	return positions;
}

/** @description Разбирает строку свойства и подтверждает позицию двоеточия по AST перед выравниванием. */
function propertyLine(line: string, lineStart: number, eligible: ReadonlySet<number>): PropertyLine | undefined {
	const match = line.match(propertyPattern);

	if (match === null) return undefined;

	const colonOffset = (match[1]?.length ?? 0) + (match[2]?.length ?? 0) + (match[3]?.length ?? 0);

	if (!eligible.has(lineStart + colonOffset)) return undefined;

	return {
		indentation : match[1] ?? '',
		key         : match[2] ?? '',
		suffix      : match[4] ?? '',
	};
}

/** @description Выравнивает двоеточия одной непрерывной группы свойств по ширине самого длинного ключа. */
function alignGroup(lines: string[], start: number, group: readonly PropertyLine[]): void {
	if (group.length < 2) return;

	const width = Math.max(...group.map((line) => line.key.length));

	for (const [offset, line] of group.entries()) {
		lines[start + offset] = `${line.indentation}${line.key}${' '.repeat(width - line.key.length)} :${line.suffix}`;
	}
}

/** @description Выравнивает двоеточия соседних типизированных свойств, подтверждённых TypeScript AST. */
export function alignColons(source: string, filepath: string): string {
	const eligible = eligibleColonPositions(source, filepath);
	const lines = source.split('\n');
	const lineStarts: number[] = [];

	let position = 0;

	for (const line of lines) {
		lineStarts.push(position);
		position += line.length + 1;
	}

	let start = 0;

	while (start < lines.length) {
		const first = propertyLine(lines[start] ?? '', lineStarts[start] ?? 0, eligible);

		if (first === undefined) {
			start += 1;
			continue;
		}

		const group: PropertyLine[] = [first];

		let end = start + 1;

		while (end < lines.length) {
			const next = propertyLine(lines[end] ?? '', lineStarts[end] ?? 0, eligible);

			if (next === undefined || next.indentation !== first.indentation) break;

			group.push(next);
			end += 1;
		}

		alignGroup(lines, start, group);
		start = end;
	}

	return lines.join('\n');
}
