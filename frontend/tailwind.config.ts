import type { Config } from "tailwindcss";

const config: Config = {
  content: [
    "./src/pages/**/*.{js,ts,jsx,tsx,mdx}",
    "./src/components/**/*.{js,ts,jsx,tsx,mdx}",
    "./src/app/**/*.{js,ts,jsx,tsx,mdx}",
  ],
  theme: {
    extend: {
      colors: {
        terminal: {
          bg: "#0b0e14",
          card: "#131722",
          border: "#232936",
          bull: "#00c087",
          bear: "#ff3b30",
        },
      },
    },
  },
  plugins: [],
};

export default config;

