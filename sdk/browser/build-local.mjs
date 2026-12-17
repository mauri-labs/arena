// Extract the import-free core reactor from the exact WASI component shipped to Arena.
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
const [component, destination] = process.argv.slice(2);
const b = fs.readFileSync(component);
let i = 8;
function unsigned() {
  let v = 0;
  for (let shift = 0; shift < 35 && i < b.length; shift += 7) {
    const c = b[i++];
    v += (c & 127) * 2 ** shift;
    if (c < 128) return v;
  }
  throw Error("Invalid component section");
}
if (b.subarray(0, 8).toString("hex") !== "0061736d0d000100")
  throw Error("Expected Wasm component");
const candidates = [];
while (i < b.length) {
  const id = unsigned(),
    size = unsigned(),
    bytes = b.subarray(i, i + size);
  i += size;
  if (bytes.length !== size) throw Error("Truncated section");
  if (id !== 1) continue;
  const mod = new WebAssembly.Module(bytes);
  const names = WebAssembly.Module.exports(mod).map((e) => e.name);
  if (
    !WebAssembly.Module.imports(mod).length &&
    [
      "memory",
      "cabi_realloc",
      "init",
      "advance",
      "view",
      "cabi_post_init",
      "cabi_post_advance",
      "cabi_post_view",
    ].every((n) => names.includes(n))
  )
    candidates.push(bytes);
}
if (candidates.length !== 1)
  throw Error(
    "Local Arena requires one self-contained match-rules v1 reactor without host imports",
  );
fs.mkdirSync(destination, { recursive: true });
fs.writeFileSync(path.join(destination, "rules.wasm"), candidates[0]);
for (const name of ["local.js", "diagnostics.js", "msgpack.js"])
  fs.copyFileSync(
    fileURLToPath(new URL(name, import.meta.url)),
    path.join(destination, name),
  );
