import { defineConfig } from "tsup";

export default defineConfig({
  entry: ["index.ts"],
  format: ["esm"],
  target: "node22",
  outDir: "dist",
  clean: true,
  // bundle all dependencies into a single file
  noExternal: [
    "fast-xml-parser",
    "undici",
    "zod",
  ],
  // openclaw is provided by host; qrcode-terminal is optional (dynamic import)
  external: ["openclaw", "qrcode-terminal"],
  // keep readable for debugging
  minify: false,
  sourcemap: true,
});
