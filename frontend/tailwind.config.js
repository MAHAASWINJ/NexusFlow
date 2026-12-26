/** Black / green / red theme (docs/implementation-plan.md §7). Contrast checked against `ink`. */
export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      colors: {
        ink: { DEFAULT: "#0b0d0c", 1: "#111413", 2: "#171b19", 3: "#1f2422", line: "#2a302d" },
        text: { DEFAULT: "#e7ece9", muted: "#9aa59f", faint: "#6b756f" },
        brand: { DEFAULT: "#22c55e", strong: "#16a34a", soft: "#0f2a1b" },
        danger: { DEFAULT: "#f05252", mark: "#d03b3b", soft: "#2a1212" },
        warn: { DEFAULT: "#fab219", soft: "#2a2110" },
      },
      fontFamily: { sans: ["Inter", "Segoe UI", "system-ui", "sans-serif"], mono: ["Cascadia Mono", "Consolas", "monospace"] },
    },
  },
  plugins: [],
};
