const mode = process.argv[2];
const deadline = setTimeout(() => process.exit(9), 120000);

if (mode === 'coordinator-fails') {
	Bun.serve({
		hostname : '127.0.0.1',
		port     : Number(process.env.HYDRA_LAB_TEST_CONTROL_PORT),
		fetch(request) {
			if (request.headers.get('authorization') !== `Bearer ${process.env.HYDRA_LAB_TEST_CONTROL_TOKEN}`) return new Response(null, { status: 403 });
			setTimeout(() => process.exit(1), 50);

			return Response.json({ accepted: true });
		},
	});
} else {
	process.on('message', (message) => {
		if (mode === 'slow' && message === 'release-slow') {
			clearTimeout(deadline);
			process.exit(0);
		}
	});

	process.stdin.resume();

	process.stdin.on('end', () => {
		if (mode === 'hold' || mode === 'slow') return;

		setTimeout(() => {
			clearTimeout(deadline);
			process.exit(mode === 'fail' ? 7 : 0);
		}, 0);
	});
}

console.log('ready');
