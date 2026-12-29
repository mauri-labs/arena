// Signed regional directory fetch and last-known-good cache.
// Import-free. Verifies exact payload bytes before JSON parse. No polling.

const PUBLIC_KEY_LEN = 32;
const SIGNATURE_LEN = 64;
const MAX_PAYLOAD_BYTES = 16 * 1024;
const MAX_ENDPOINTS = 16;
const MAX_FIELD_LEN = 256;
const MAX_URL_LEN = 2048;
const MAX_CACHE_CHARS = (MAX_PAYLOAD_BYTES + SIGNATURE_LEN) * 2 + 128;
const SIG_HEADER = "x-mauri-regional-signature";
const CACHE_PREFIX = "mauri.regional.lkg.v1:";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
const memoryCache = new Map();
const acceptedRevision = new Map();

function fail(message) {
  throw Error(message || "regional resolve failed");
}

function offline(cause) {
  const err = Error("offline");
  err.offline = true;
  err.cause = cause;
  return err;
}

function nowSeconds() {
  const ms = Date.now();
  if (!Number.isFinite(ms) || ms < 0) fail("invalid clock");
  return Math.floor(ms / 1000);
}

function boundField(value) {
  if (typeof value !== "string" || value.length === 0 || value.length > MAX_FIELD_LEN) {
    fail("invalid field");
  }
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (c < 0x20 || c === 0x7f) fail("invalid field");
  }
  return value;
}

function hexNibble(ch) {
  if (ch >= 48 && ch <= 57) return ch - 48;
  if (ch >= 97 && ch <= 102) return ch - 87;
  if (ch >= 65 && ch <= 70) return ch - 55;
  return -1;
}

function fromHex(text, expectedLen) {
  if (typeof text !== "string" || text.length !== expectedLen * 2) fail("invalid hex");
  const out = new Uint8Array(expectedLen);
  for (let i = 0; i < expectedLen; i++) {
    const hi = hexNibble(text.charCodeAt(i * 2));
    const lo = hexNibble(text.charCodeAt(i * 2 + 1));
    if (hi < 0 || lo < 0) fail("invalid hex");
    out[i] = (hi << 4) | lo;
  }
  return out;
}

function toHex(bytes) {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i].toString(16).padStart(2, "0");
  }
  return out;
}

function isIPv4(host) {
  const parts = host.split(".");
  if (parts.length !== 4) return false;
  for (const part of parts) {
    if (!/^(0|[1-9][0-9]{0,2})$/.test(part)) return false;
    if (Number(part) > 255) return false;
  }
  return true;
}

function isIPv6(host) {
  if (typeof host !== "string" || host.length < 2 || host.length > 45) return false;
  if (!/^[0-9A-Fa-f:.]+$/.test(host) || host.includes(":::")) return false;
  let core = host;
  let extra = 0;
  if (host.includes(".")) {
    const idx = host.lastIndexOf(":");
    if (idx < 0 || !isIPv4(host.slice(idx + 1))) return false;
    core = host[idx - 1] === ":" ? host.slice(0, idx + 1) : host.slice(0, idx);
    extra = 2;
  }
  const compress = core.includes("::");
  if ((core.match(/::/g) || []).length > 1) return false;
  if (core.startsWith(":") && !core.startsWith("::")) return false;
  if (core.endsWith(":") && !core.endsWith("::")) return false;
  const sides = compress ? core.split("::") : [core];
  const groups = [];
  for (const side of sides) {
    if (!side) continue;
    for (const group of side.split(":")) groups.push(group);
  }
  if (!compress && groups.length + extra !== 8) return false;
  if (compress && groups.length + extra >= 8) return false;
  for (const group of groups) {
    if (!/^[0-9A-Fa-f]{1,4}$/.test(group)) return false;
  }
  return true;
}

function isHostname(host) {
  if (!host || host.length > 253 || host.startsWith(".") || host.endsWith(".")) return false;
  if (host.includes("..")) return false;
  if (/^[0-9.]+$/.test(host)) return isIPv4(host);
  const labels = host.split(".");
  for (const label of labels) {
    if (!label || label.length > 63) return false;
    if (!/^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$/.test(label)) return false;
  }
  return true;
}

function validatePortText(port) {
  if (!port || port.length > 5 || !/^[0-9]+$/.test(port)) fail("invalid origin");
  if (port.length > 1 && port.startsWith("0")) fail("invalid origin");
  const value = Number(port);
  if (value < 1 || value > 65535) fail("invalid origin");
}

function httpsOrigin(value) {
  if (typeof value !== "string" || value.length === 0 || value.length > MAX_FIELD_LEN) {
    fail("invalid origin");
  }
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (c <= 0x20 || c === 0x7f) fail("invalid origin");
  }
  if (value.includes("@") || value.includes("?") || value.includes("#") || value.includes("\\")) {
    fail("invalid origin");
  }
  if (!value.startsWith("https://")) fail("invalid origin");
  const rest = value.slice(8);
  if (!rest || rest.startsWith("/") || rest.includes("/")) fail("invalid origin");
  if (rest.startsWith("[")) {
    const end = rest.indexOf("]");
    if (end < 2) fail("invalid origin");
    const host = rest.slice(1, end);
    if (!isIPv6(host)) fail("invalid origin");
    const after = rest.slice(end + 1);
    if (after) {
      if (!after.startsWith(":")) fail("invalid origin");
      validatePortText(after.slice(1));
      if (after.slice(1) === "443") fail("invalid origin");
    }
  } else {
    if (rest.includes("]") || rest.split(":").length > 2) fail("invalid origin");
    const colon = rest.lastIndexOf(":");
    let host = rest;
    if (colon >= 0) {
      host = rest.slice(0, colon);
      const port = rest.slice(colon + 1);
      validatePortText(port);
      if (port === "443") fail("invalid origin");
    }
    if (!host || !isHostname(host)) fail("invalid origin");
  }
  let parsed;
  try {
    parsed = new URL(value);
  } catch {
    fail("invalid origin");
  }
  if (parsed.protocol !== "https:") fail("invalid origin");
  if (parsed.username || parsed.password) fail("invalid origin");
  if (parsed.search || parsed.hash) fail("invalid origin");
  if (parsed.pathname !== "/" && parsed.pathname !== "") fail("invalid origin");
  if (parsed.origin !== value) fail("invalid origin");
  return parsed.origin;
}

function validateDirectoryUrl(url) {
  if (typeof url !== "string" || url.length === 0 || url.length > MAX_URL_LEN) fail("invalid url");
  for (let i = 0; i < url.length; i++) {
    const c = url.charCodeAt(i);
    if (c <= 0x20 || c === 0x7f) fail("invalid url");
  }
  if (url.includes("@") || url.includes("#") || url.includes("\\")) fail("invalid url");
  if (!url.startsWith("https://")) fail("invalid url");
  let parsed;
  try {
    parsed = new URL(url);
  } catch {
    fail("invalid url");
  }
  if (parsed.protocol !== "https:") fail("invalid url");
  if (parsed.username || parsed.password) fail("invalid url");
  if (parsed.hash) fail("invalid url");
  if (!parsed.hostname) fail("invalid url");
  return parsed.href;
}

function cacheKey(url, publicKey, scope, game, release) {
  return CACHE_PREFIX + url + "\n" + publicKey.toLowerCase() + "\n" + scope + "\n" + game + "\n" +
    release;
}

function readStore(key) {
  const mem = memoryCache.get(key);
  if (typeof mem === "string") return mem;
  try {
    const store = globalThis.localStorage;
    if (store && typeof store.getItem === "function") {
      const value = store.getItem(key);
      if (typeof value === "string") return value;
    }
  } catch {
    // Persistence is optional; memory still holds last-known-good.
  }
  return null;
}

function writeStore(key, value) {
  memoryCache.set(key, value);
  try {
    const store = globalThis.localStorage;
    if (store && typeof store.setItem === "function") store.setItem(key, value);
  } catch {
    // Ignore quota and access errors; memory cache remains available.
  }
}

function encodeCache(signatureHex, payload) {
  return JSON.stringify({
    v: 1,
    signature: signatureHex.toLowerCase(),
    payload: toHex(payload),
  });
}

function decodeCache(raw) {
  if (typeof raw !== "string" || raw.length === 0 || raw.length > MAX_CACHE_CHARS) fail("invalid cache");
  let value;
  try {
    value = JSON.parse(raw);
  } catch {
    fail("invalid cache");
  }
  if (!value || typeof value !== "object" || Array.isArray(value)) fail("invalid cache");
  if (value.v !== 1) fail("invalid cache");
  if (typeof value.signature !== "string" || typeof value.payload !== "string") fail("invalid cache");
  if (value.payload.length % 2 !== 0 || value.payload.length > MAX_PAYLOAD_BYTES * 2) {
    fail("invalid cache");
  }
  const signature = fromHex(value.signature, SIGNATURE_LEN);
  const payload = fromHex(value.payload, value.payload.length / 2);
  return { signature, payload };
}

async function sha256Hex(text) {
  const digest = await globalThis.crypto.subtle.digest("SHA-256", encoder.encode(text));
  return toHex(new Uint8Array(digest));
}

async function verifySignature(publicKeyBytes, signatureBytes, payload) {
  const subtle = globalThis.crypto && globalThis.crypto.subtle;
  if (!subtle) fail("crypto unavailable");
  let key;
  try {
    key = await subtle.importKey("raw", publicKeyBytes, { name: "Ed25519" }, false, ["verify"]);
  } catch {
    fail("invalid public key");
  }
  let ok = false;
  try {
    ok = await subtle.verify({ name: "Ed25519" }, key, signatureBytes, payload);
  } catch {
    fail("invalid signature");
  }
  if (ok !== true) fail("invalid signature");
}

function requiredString(obj, name) {
  return boundField(obj[name]);
}

function requiredU64(obj, name) {
  const value = obj[name];
  if (!Number.isSafeInteger(value) || value < 1) fail("invalid field");
  return value;
}

async function parseAndValidate(payload, expected) {
  let text;
  try {
    text = decoder.decode(payload);
  } catch {
    fail("invalid json");
  }
  let value;
  try {
    value = JSON.parse(text);
  } catch {
    fail("invalid json");
  }
  if (!value || typeof value !== "object" || Array.isArray(value)) fail("invalid json");
  const scope = requiredString(value, "scope");
  const game = requiredString(value, "game");
  const release = requiredString(value, "release");
  const revision = requiredU64(value, "revision");
  const expiry = requiredU64(value, "expiry");
  if (scope !== expected.scope) fail("scope mismatch");
  if (game !== expected.game) fail("game mismatch");
  if (release !== expected.release) fail("release mismatch");
  if (!expected.skipExpiry && expected.now >= expiry) fail("expired");
  const endpoints = value.endpoints;
  if (!Array.isArray(endpoints) || endpoints.length === 0 || endpoints.length > MAX_ENDPOINTS) {
    fail("invalid endpoints");
  }
  const seen = new Set();
  const routes = [];
  for (const item of endpoints) {
    const origin = httpsOrigin(item);
    if (seen.has(origin)) fail("duplicate origin");
    seen.add(origin);
    routes.push({ origin, id: await sha256Hex(origin) });
  }
  return { revision, expiry, routes };
}

async function verifyPayload(publicKeyBytes, signatureBytes, payload, expected) {
  if (!(payload instanceof Uint8Array)) fail("invalid payload");
  if (payload.byteLength > MAX_PAYLOAD_BYTES) fail("payload too large");
  if (!(signatureBytes instanceof Uint8Array) || signatureBytes.byteLength !== SIGNATURE_LEN) {
    fail("invalid signature");
  }
  await verifySignature(publicKeyBytes, signatureBytes, payload);
  return parseAndValidate(payload, expected);
}

function rejectRollback(key, revision) {
  const prev = acceptedRevision.has(key) ? acceptedRevision.get(key) : null;
  if (prev != null && revision < prev) fail("regional rollback");
}

function acceptRevision(key, revision) {
  rejectRollback(key, revision);
  acceptedRevision.set(key, revision);
}

async function revisionFloor(key, publicKeyBytes, expected) {
  if (acceptedRevision.has(key)) return acceptedRevision.get(key);
  const raw = readStore(key);
  if (!raw) return null;
  try {
    const cached = decodeCache(raw);
    const list = await verifyPayload(publicKeyBytes, cached.signature, cached.payload, {
      ...expected,
      skipExpiry: true,
    });
    acceptedRevision.set(key, list.revision);
    return list.revision;
  } catch {
    return null;
  }
}

async function readBounded(response) {
  const lengthHeader = response.headers && typeof response.headers.get === "function"
    ? response.headers.get("content-length")
    : null;
  if (lengthHeader != null && lengthHeader !== "") {
    if (!/^[0-9]+$/.test(lengthHeader)) fail("invalid length");
    const declared = Number(lengthHeader);
    if (!Number.isSafeInteger(declared) || declared > MAX_PAYLOAD_BYTES) fail("payload too large");
  }
  if (response.body && typeof response.body.getReader === "function") {
    const reader = response.body.getReader();
    const chunks = [];
    let total = 0;
    for (;;) {
      const step = await reader.read();
      if (step.done) break;
      const chunk = step.value;
      if (!(chunk instanceof Uint8Array)) fail("invalid body");
      total += chunk.byteLength;
      if (total > MAX_PAYLOAD_BYTES) {
        try {
          await reader.cancel();
        } catch {
          // The oversize failure is already decided.
        }
        fail("payload too large");
      }
      chunks.push(chunk);
    }
    const out = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      out.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return out;
  }
  if (typeof response.arrayBuffer !== "function") fail("invalid body");
  const buf = new Uint8Array(await response.arrayBuffer());
  if (buf.byteLength > MAX_PAYLOAD_BYTES) fail("payload too large");
  return buf;
}

async function fetchSigned(url) {
  const fetchFn = globalThis.fetch;
  if (typeof fetchFn !== "function") throw offline();
  let response;
  try {
    response = await fetchFn(url, {
      method: "GET",
      redirect: "error",
      credentials: "omit",
      cache: "no-store",
      referrerPolicy: "no-referrer",
      headers: { Accept: "application/json" },
    });
  } catch (err) {
    throw offline(err);
  }
  if (!response || response.redirected === true) fail("redirect rejected");
  if (typeof response.url === "string" && response.url && response.url !== url) {
    const resolved = new URL(url).href;
    if (response.url !== resolved && response.url !== url) fail("redirect rejected");
  }
  if (response.ok !== true || response.status !== 200) fail("fetch failed");
  const header = response.headers && typeof response.headers.get === "function"
    ? response.headers.get(SIG_HEADER)
    : null;
  if (typeof header !== "string") fail("missing signature");
  const signature = fromHex(header.trim(), SIGNATURE_LEN);
  const payload = await readBounded(response);
  return { payload, signature, signatureHex: toHex(signature) };
}

async function fromCache(key, publicKeyBytes, expected) {
  const raw = readStore(key);
  if (!raw) fail("offline cache missing");
  const cached = decodeCache(raw);
  const list = await verifyPayload(publicKeyBytes, cached.signature, cached.payload, {
    ...expected,
    now: nowSeconds(),
  });
  rejectRollback(key, list.revision);
  acceptedRevision.set(key, list.revision);
  return { routes: list.routes, expiry: list.expiry };
}

export async function resolveRegions(options) {
  if (!options || typeof options !== "object") fail("invalid options");
  const url = validateDirectoryUrl(options.url);
  const publicKeyBytes = fromHex(options.publicKey, PUBLIC_KEY_LEN);
  const scope = boundField(options.scope);
  const game = boundField(options.game);
  const release = boundField(options.release);
  const publicKey = toHex(publicKeyBytes);
  const expected = { scope, game, release };
  const key = cacheKey(url, publicKey, scope, game, release);
  await revisionFloor(key, publicKeyBytes, expected);

  let fetched = null;
  try {
    fetched = await fetchSigned(url);
  } catch (err) {
    if (err && err.offline === true) return fromCache(key, publicKeyBytes, expected);
    throw err;
  }

  const list = await verifyPayload(publicKeyBytes, fetched.signature, fetched.payload, {
    ...expected,
    now: nowSeconds(),
  });
  acceptRevision(key, list.revision);
  writeStore(key, encodeCache(fetched.signatureHex, fetched.payload));
  return { routes: list.routes, expiry: list.expiry };
}
