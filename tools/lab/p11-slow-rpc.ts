import { connect as h2connect, constants } from 'node:http2';
import { connect as tlsConnect } from 'node:tls';

// Owned local test server only. Values are private paths, never key bytes in argv.
const c = JSON.parse(process.env.HYDRA_P11_SLOW_RPC_CONFIG ?? '{}') as {
	port : number;
	dns  : string;
	ca   : string;
	cert : string;
	key  : string;
	site : string;
	path : string;
};

if (!Number.isInteger(c.port) || c.port < 1 || c.port > 65535) throw new Error('slow_rpc_fixture_config');

const socket = tlsConnect({
	host               : '127.0.0.1',
	port               : c.port,
	servername         : c.dns,
	ca                 : await Bun.file(c.ca).text(),
	cert               : await Bun.file(c.cert).text(),
	key                : await Bun.file(c.key).text(),
	rejectUnauthorized : true,
	ALPNProtocols      : ['h2'],
});
const session = h2connect(`https://127.0.0.1:${c.port}`, { createConnection: () => socket });

session.on('error', () => {});
socket.on('error', () => {});

await new Promise<void>((resolve, reject) => {
	session.once('connect', resolve);
	session.once('error', () => reject(new Error('slow_rpc_connect')));
});

const streams = [0, 1].map(() => {
	const stream = session.request({ ':method': 'POST', ':path': c.path, 'content-type': 'application/grpc', te: 'trailers', 'x-s3-hydra-site-id': c.site });

	stream.on('error', () => {});
	stream.on('data', () => {});
	stream.write(Buffer.from([0, 0, 0, 0, 100, 0])); // A declared100-byte message remains incomplete; no grpc-timeout.

	return stream;
});

console.log('ready');

const limit = setTimeout(() => process.exit(2), 10000);

for await (const _chunk of Bun.stdin.stream()) break;
clearTimeout(limit);

for (const stream of streams) stream.close(constants.NGHTTP2_CANCEL);
session.destroy();
socket.destroy();
