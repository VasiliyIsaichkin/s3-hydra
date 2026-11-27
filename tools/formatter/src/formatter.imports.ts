import { builtinModules } from 'node:module';

import ts from 'typescript';

/** @description Декларация импорта и признаки для безопасной сортировки. */
interface ImportEntry {
	/** @description Номер группы сортировки импорта. */
	readonly group: number;

	/** @description Путь импортируемого модуля. */
	readonly source: string;

	/** @description Текст декларации импорта. */
	readonly text: string;

	/** @description Признак импорта только типов. */
	readonly typeOnly: boolean;

	/** @description Признак импорта ради побочных эффектов, порядок которого сохраняется. */
	readonly sideEffect: boolean;
}

/** @description Сортирует переданный сегмент импортов по группе, type-only признаку и module specifier. */
function sortSegment(entries: readonly ImportEntry[], indentation: string): string {
	return [...entries]
		.sort((left, right) => left.group - right.group || Number(left.typeOnly) - Number(right.typeOnly) || left.source.localeCompare(right.source))
		.map((entry, index, sorted) => {
			if (index === 0) return entry.text;

			const separator = sorted[index - 1]?.group !== entry.group ? '\n\n' : '\n';

			return `${separator}${indentation}${entry.text}`;
		})
		.join('');
}

/** @description Определяет группу сортировки module specifier по правилам workspace. */
function importGroup(specifier: string): number {
	if (specifier === 'bun' || specifier.startsWith('bun:') || specifier.startsWith('node:') || builtinModules.includes(specifier)) return 0;

	switch (specifier.slice(0, specifier.indexOf('/') + 1)) {
		case '@s3-hydra/':
			return 2;

		case '#s3-hydra/':
			return 3;

		case '~/':
			return 4;

		case './':
		case '../':
			return 5;

		default:
			return 1;
	}
}

/** @description Находит конец import declaration вместе с его завершающими комментариями. */
function importEnd(source: string, statement: ts.ImportDeclaration): number {
	const comments = ts.getTrailingCommentRanges(source, statement.getEnd()) ?? [];

	return comments.at(-1)?.end ?? statement.getEnd();
}

/** @description Сортирует непрерывный блок импортов по группам, сохраняя комментарии и границы импортов с побочными эффектами. */
export function sortImports(source: string, filepath: string): string {
	const sourceFile = ts.createSourceFile(filepath, source, ts.ScriptTarget.Latest, true, filepath.endsWith('.tsx') ? ts.ScriptKind.TSX : ts.ScriptKind.TS);
	const imports = sourceFile.statements.filter(ts.isImportDeclaration);

	if (imports.length < 2) return source;

	const firstNonImport = sourceFile.statements.findIndex((statement) => !ts.isImportDeclaration(statement));

	if (firstNonImport >= 0 && firstNonImport < imports.length) return source;

	const firstStart = imports[0]?.getStart(sourceFile) ?? 0;
	const indentation = source.slice(source.lastIndexOf('\n', firstStart - 1) + 1, firstStart);
	const entries: ImportEntry[] = imports.map((statement, index) => {
		const sourceValue = ts.isStringLiteral(statement.moduleSpecifier) ? statement.moduleSpecifier.text : '';
		const previous = imports[index - 1];
		const previousEnd = previous === undefined ? statement.getStart(sourceFile) : importEnd(source, previous);
		const leadingTrivia = source.slice(previousEnd, statement.getStart(sourceFile)).trim();
		const entryEnd = importEnd(source, statement);
		const declaration = source.slice(statement.getStart(sourceFile), entryEnd).trim();

		return {
			group      : importGroup(sourceValue),
			source     : sourceValue,
			text       : leadingTrivia.length === 0 ? declaration : `${leadingTrivia}\n${indentation}${declaration}`,
			typeOnly   : statement.importClause?.isTypeOnly ?? false,
			sideEffect : statement.importClause === undefined,
		};
	});

	const blocks: string[] = [];

	let segment: ImportEntry[] = [];

	for (const entry of entries) {
		if (!entry.sideEffect) {
			segment.push(entry);
			continue;
		}

		if (segment.length > 0) blocks.push(sortSegment(segment, indentation));
		blocks.push(entry.text);
		segment = [];
	}

	if (segment.length > 0) blocks.push(sortSegment(segment, indentation));

	const replacement = blocks.join(`\n\n${indentation}`);
	const start = imports[0]?.getStart(sourceFile);
	const lastImport = imports.at(-1);
	const end = lastImport === undefined ? undefined : importEnd(source, lastImport);

	return start === undefined || end === undefined ? source : `${source.slice(0, start)}${replacement}${source.slice(end)}`;
}
