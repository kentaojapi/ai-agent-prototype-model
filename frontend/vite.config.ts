import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// /api/* を FastAPI に転送する（/api は取り除く）。docker compose 版では VITE_API_TARGET で上書き。
const apiTarget = process.env.VITE_API_TARGET ?? "http://localhost:8000";

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/api": {
        target: apiTarget,
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, ""),
      },
    },
  },
});
