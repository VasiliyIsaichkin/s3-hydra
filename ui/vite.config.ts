import { createHash } from 'node:crypto';

import vue from '@vitejs/plugin-vue';
import { defineConfig, type Plugin } from 'vite';

const prelude = `try{if(localStorage.getItem('hydra.theme')==='light')document.documentElement.dataset.mode='light'}catch{}`;
const themeAsset = 'assets/theme-' + createHash('sha256').update(prelude).digest('hex').slice(0, 16) + '.js';

const firstPaint: Plugin = {
	name: 'hydra-first-paint',
	configureServer(server) {
		server.middlewares.use('/' + themeAsset, (_request, response) => {
			response.setHeader('Content-Type', 'text/javascript; charset=utf-8');
			response.end(prelude);
		});
	},
	buildStart() {
		this.emitFile({ type: 'asset', name: 'theme-prelude.js', fileName: themeAsset, source: prelude });
	},
	transformIndexHtml: {
		order   : 'post',
		handler : () => [{ tag: 'script', attrs: { src: '/' + themeAsset }, injectTo: 'head-prepend' }],
	},
};

export default defineConfig({
	plugins : [vue(), firstPaint],
	build   : { manifest: true, sourcemap: false },
	server  : { host: '127.0.0.1', cors: false, strictPort: true },
});
