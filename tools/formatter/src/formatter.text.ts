import { extname } from 'node:path';

import { plugin as pugPlugin } from '@prettier/plugin-pug';
import { format as prettierFormat } from 'prettier';

import { alignColons } from './formatter.colons';
import { indentDescriptionCalls } from './formatter.description-calls';
import { addDescriptionSpacing, splitDescriptionComments } from './formatter.descriptions';
import { sortImports } from './formatter.imports';
import { addPugSpacing } from './formatter.pug';
import { addSpacing } from './formatter.spacing';
import { formatVueBlocks } from './formatter.vue';

const nativeParsers: Readonly<Record<string, string>> = { '.json': 'json', '.vue': 'vue', '.html': 'html', '.css': 'css', '.pug': 'pug' };
const pugOptions = { pugFramework: 'vue', pugAttributeSeparator: 'always', pugSingleQuote: false };

/** @description Параметры выбора синтаксиса форматируемого файла. */
export interface FormatOptions {
	/** @description Путь файла для выбора парсера форматирования. */
	readonly filepath: string;
}

/** @description Применяет единые AST-правила к TypeScript, включая уже отформатированные script-блоки Vue. */
function formatTypeScript(source: string, filepath: string): string {
	const described = indentDescriptionCalls(splitDescriptionComments(source, filepath), filepath);
	const aligned = alignColons(sortImports(described, filepath), filepath);

	return addDescriptionSpacing(addSpacing(aligned, filepath), filepath);
}

/** @description Форматирует файл штатным парсером и применяет общие правила TypeScript и вертикальных отступов Vue/Pug. */
export async function formatText(source: string, options: FormatOptions): Promise<string> {
	const extension = extname(options.filepath).toLowerCase();
	const parser = nativeParsers[extension] ?? 'typescript';
	const native = parser !== 'typescript';
	const prepared = native ? source : splitDescriptionComments(source, options.filepath);
	const prettierOutput = await prettierFormat(prepared, {
		endOfLine : 'lf',
		filepath  : options.filepath,
		parser,
		plugins: extension === '.vue' || extension === '.pug' ? [pugPlugin] : [],
		...pugOptions,
		printWidth                        : 160,
		semi                              : true,
		singleQuote                       : true,
		tabWidth                          : 4,
		trailingComma                     : 'all',
		useTabs                           : true,
		vueIndentScriptAndStyle           : true,
		pugSingleFileComponentIndentation : true,
	});

	switch (extension) {
		case '.vue':
			return formatVueBlocks(prettierOutput, options.filepath, formatTypeScript);

		case '.pug':
			return addPugSpacing(prettierOutput);

		default:
			return native ? prettierOutput : `${formatTypeScript(prettierOutput, options.filepath).trimEnd()}\n`;
	}
}
