// A static server for the assembled site under a path prefix, the way GitHub Pages
// serves a project site (https://<user>.github.io/ringlog/). Anything outside the
// prefix is a 404, so an absolute asset path in the page fails the test instead of
// working by accident. Like Pages, it gzips text and the .wasm when asked.
//
//   node web/test/serve.mjs <site dir> [port] [prefix]     defaults: 8137 /ringlog/
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import zlib from "node:zlib";

const [dir, portArg, prefixArg] = process.argv.slice(2);
if (!dir) { console.error("usage: node serve.mjs <site dir> [port] [prefix]"); process.exit(2); }
const root = path.resolve(dir);
const port = Number(portArg || 8137);
const prefix = prefixArg || "/ringlog/";
const TYPES = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".mjs": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8", ".json": "application/json", ".wasm": "application/wasm", ".svg": "image/svg+xml", ".png": "image/png", ".jpg": "image/jpeg", ".mp4": "video/mp4", ".ico": "image/x-icon", ".webmanifest": "application/manifest+json" };
const gzCache = new Map();

const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://x");
  let p = decodeURIComponent(url.pathname);
  if (p === prefix.slice(0, -1)) { res.writeHead(301, { Location: prefix }); return res.end(); }
  if (!p.startsWith(prefix)) { res.writeHead(404); return res.end("not under " + prefix); }
  p = p.slice(prefix.length) || "index.html";
  if (p.endsWith("/")) p += "index.html";
  const file = path.join(root, p);
  if (!file.startsWith(root) || !fs.existsSync(file) || !fs.statSync(file).isFile()) { res.writeHead(404); return res.end("not found"); }
  const type = TYPES[path.extname(file)] || "application/octet-stream";
  const headers = { "Content-Type": type, "Cache-Control": "no-cache" };
  let body = fs.readFileSync(file);
  if (/gzip/.test(req.headers["accept-encoding"] || "") && /text|json|wasm|svg/.test(type)) {
    const key = file + ":" + fs.statSync(file).mtimeMs;
    if (!gzCache.has(key)) gzCache.set(key, zlib.gzipSync(body, { level: 6 }));
    body = gzCache.get(key);
    headers["Content-Encoding"] = "gzip";
  }
  const range = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || "");
  if (range && !headers["Content-Encoding"] && (range[1] || range[2])) {
    const size = body.length;
    const from = range[1] ? Number(range[1]) : Math.max(0, size - Number(range[2]));
    const to = range[1] && range[2] ? Math.min(Number(range[2]), size - 1) : size - 1;
    if (from <= to) {
      res.writeHead(206, { ...headers, "Accept-Ranges": "bytes", "Content-Range": `bytes ${from}-${to}/${size}`, "Content-Length": to - from + 1 });
      return res.end(req.method === "HEAD" ? undefined : body.subarray(from, to + 1));
    }
  }
  headers["Content-Length"] = body.length;
  res.writeHead(200, headers);
  res.end(req.method === "HEAD" ? undefined : body);
});
server.listen(port, "127.0.0.1", () => console.log(`serving ${root} at http://127.0.0.1:${port}${prefix}`));
for (const sig of ["SIGINT", "SIGTERM"]) process.on(sig, () => server.close(() => process.exit(0)));
