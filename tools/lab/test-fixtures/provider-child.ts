export {};

const mode = process.argv[2];

console.log(
	mode === 'invalid' ? 'invalid-json' : JSON.stringify({ status: mode === 'fail' ? 'FAIL' : 'PASS', cleanup: mode === 'pending' ? 'pending' : 'clean' }),
);

process.exitCode = mode === 'exit' ? 7 : 0;
