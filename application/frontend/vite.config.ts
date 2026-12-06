import { createLogger, defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// Dev proxy errors must not log GPS-derived bbox or place query strings.
const logger = createLogger()
const writeError = logger.error.bind(logger)
logger.error = (message, options) => writeError(
  message.replace(/(\/api\/[^\s?]*)\?[^\s]*/g, '$1?[query-redacted]'), options,
)

export default defineConfig({
  customLogger: logger,
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:8000',
        changeOrigin: true,
      },
    },
  },
})
