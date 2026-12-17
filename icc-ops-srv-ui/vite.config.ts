import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
    plugins: [react()],
    server: {
        port: 3000,
        proxy: {
            // 将所有 /api/cdc 的请求转发到 Spring Boot 后端
            '/api': {
                target: 'http://localhost:9080',
                changeOrigin: true,
            },
        },
    },
});