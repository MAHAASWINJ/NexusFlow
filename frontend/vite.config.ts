import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In development the API runs on 127.0.0.1:18000; in production FastAPI serves the built files itself.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": "http://127.0.0.1:18000",
      "/health": "http://127.0.0.1:18000",
      "/ws": { target: "ws://127.0.0.1:18000", ws: true },
    },
  },
  build: { chunkSizeWarningLimit: 1200 },
});
