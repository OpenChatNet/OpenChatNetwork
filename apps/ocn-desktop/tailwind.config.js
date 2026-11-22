/** @type {import('tailwindcss').Config} */
export default {
  content: ["index.html", "src/**/*.{ts,tsx}"],
  corePlugins: { preflight: true },
  theme: {
    extend: {
      fontFamily: {
        sans: "var(--font-sans)",
        mono: "var(--font-mono)",
      },
    },
  },
  plugins: [],
};
