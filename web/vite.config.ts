import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// https://vite.dev/config/
export default defineConfig({
  plugins: [react()],
  resolve: {
    dedupe: ['react', 'react-dom'],
  },
  server: {
    proxy: {
      '/v1': {
        target: 'http://127.0.0.1:8000',
        // 保留原 Host，后端据此与 Origin 比对拒绝跨站请求。
        changeOrigin: false,
      },
    },
  },
})
