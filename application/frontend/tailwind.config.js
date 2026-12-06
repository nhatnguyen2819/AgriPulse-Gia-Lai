/** @type {import('tailwindcss').Config} */
export default {
  content: ['./index.html', './src/**/*.{js,ts,jsx,tsx}'],
  theme: {
    extend: {
      colors: {
        agri: {
          50: '#f2f9f4',
          100: '#e0f2e5',
          500: '#2d8a4e',
          600: '#226f3e',
          700: '#1b5832',
          900: '#123922',
        },
        basalt: {
          50: '#faf7f5',
          500: '#8d5524',
          700: '#5e3818',
        },
      },
    },
  },
  plugins: [],
}
