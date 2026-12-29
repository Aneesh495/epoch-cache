import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
const src = new URL("dist/", import.meta.url);
const dest = new URL("../_site/", import.meta.url);
await mkdir(dest);
for (const name of ["app.js", "style.css", "sample.json"]) {
  await copyFile(new URL(name, src), new URL(name, dest));
}
const html = await readFile(new URL("index.html", src), "utf8");
if (!html.includes('<html lang="en">') || !html.includes('<main>')) throw new Error("Unexpected viewer layout");
await writeFile(new URL("index.html", dest), html
  .replace('<html lang="en">', '<html lang="en" data-hosted-evidence="true">')
  .replace('<main>', '<main><p class="kicker">Read-only hosted evidence · synthetic trace replay · no live cache service</p>'));
