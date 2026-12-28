// Validate caller-supplied ICE servers. This module never contacts a network
// or inserts a default STUN/TURN endpoint. Empty config is LAN only.

const MAX_SERVERS = 4;
const MAX_URLS = 4;
const MAX_URL_CHARS = 256;
const MAX_HOST_CHARS = 253;
const MAX_USER_CHARS = 256;
const MAX_CRED_CHARS = 256;
const MAX_TTL_MS = 60 * 60 * 1000;
const SCHEMES = new Set(["stun", "stuns", "turn", "turns"]);

function fail() {
  throw Error("invalid ice config");
}

function lanDefault() {
  return { iceServers: [], relayOnly: false };
}

function plainObject(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function boundedString(value, max) {
  return typeof value === "string" && value.length > 0 && value.length <= max &&
    !/[\u0000-\u001f\u007f]/.test(value);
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
    // Keep both colons when IPv4 follows "::", as in "::192.0.2.1".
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
  if (!host || host.length > MAX_HOST_CHARS || host.endsWith(".")) return false;
  if (/^[0-9.]+$/.test(host)) return false;
  const labels = host.split(".");
  for (const label of labels) {
    if (!label || label.length > 63) return false;
    if (!/^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$/.test(label)) return false;
  }
  return true;
}

function parsePort(text) {
  if (!/^[1-9][0-9]{0,4}$/.test(text)) fail();
  const port = Number(text);
  if (port > 65535) fail();
  return port;
}

function parseIceUrl(url) {
  if (!boundedString(url, MAX_URL_CHARS) || /\s/.test(url)) fail();
  const colon = url.indexOf(":");
  if (colon <= 0) fail();
  const scheme = url.slice(0, colon).toLowerCase();
  if (!SCHEMES.has(scheme)) fail();
  let rest = url.slice(colon + 1);
  if (!rest || rest.startsWith("//") || rest.includes("@") || rest.includes("#") ||
      rest.includes("/") || rest.includes("\\")) fail();

  let query = "";
  const q = rest.indexOf("?");
  if (q >= 0) {
    query = rest.slice(q + 1);
    rest = rest.slice(0, q);
    if (!query || rest.includes("?")) fail();
  }

  let host;
  let portText;
  if (rest.startsWith("[")) {
    const end = rest.indexOf("]");
    if (end < 2) fail();
    host = rest.slice(1, end);
    if (!isIPv6(host)) fail();
    const after = rest.slice(end + 1);
    if (after) {
      if (!after.startsWith(":") || after.length < 2) fail();
      portText = after.slice(1);
    }
  } else {
    if (rest.includes(":") && rest.indexOf(":") !== rest.lastIndexOf(":")) fail();
    const split = rest.lastIndexOf(":");
    if (split >= 0) {
      host = rest.slice(0, split);
      portText = rest.slice(split + 1);
      if (!host || !portText) fail();
    } else {
      host = rest;
    }
    if (!isIPv4(host) && !isHostname(host)) fail();
  }
  if (portText != null) parsePort(portText);

  const turn = scheme === "turn" || scheme === "turns";
  if (query) {
    if (!turn) fail();
    if (query !== "transport=udp" && query !== "transport=tcp") fail();
  }
  return { turn };
}

function copyUrls(urls) {
  if (typeof urls === "string") {
    return { value: urls, turn: parseIceUrl(urls).turn, count: 1 };
  }
  if (!Array.isArray(urls) || urls.length < 1 || urls.length > MAX_URLS) fail();
  const copied = [];
  let turn = false;
  for (const url of urls) {
    if (typeof url !== "string") fail();
    const parsed = parseIceUrl(url);
    if (parsed.turn) turn = true;
    copied.push(url);
  }
  return { value: copied, turn, count: copied.length };
}

function copyServer(server) {
  if (!plainObject(server)) fail();
  if (!("urls" in server)) fail();
  const urls = copyUrls(server.urls);
  const out = { urls: urls.value };
  const hasUser = server.username != null;
  const hasCred = server.credential != null;
  if (hasUser) {
    if (!boundedString(server.username, MAX_USER_CHARS)) fail();
    out.username = server.username;
  }
  if (hasCred) {
    if (!boundedString(server.credential, MAX_CRED_CHARS)) fail();
    out.credential = server.credential;
  }
  if (hasUser !== hasCred) fail();
  if (urls.turn && (!hasUser || !hasCred)) fail();
  return { server: out, turn: urls.turn, count: urls.count };
}

function checkExpiry(expiresAt, now, turn) {
  if (expiresAt == null) {
    if (turn) fail();
    return;
  }
  if (!Number.isSafeInteger(expiresAt) || !Number.isFinite(now)) fail();
  const ttl = expiresAt - now;
  if (ttl <= 0 || ttl > MAX_TTL_MS) fail();
}

export function validateIceConfig(value, now = Date.now()) {
  if (value == null) return lanDefault();
  if (!plainObject(value)) fail();
  const keys = Object.keys(value);
  if (keys.length === 0) return lanDefault();

  const rawServers = value.iceServers;
  const relayOnly = value.relayOnly;
  const emptyServers = rawServers == null || (Array.isArray(rawServers) && rawServers.length === 0);
  if (emptyServers && (relayOnly == null || relayOnly === false) && value.expiresAt == null &&
      keys.every((key) => key === "iceServers" || key === "relayOnly")) {
    return lanDefault();
  }

  if (!Array.isArray(rawServers) || rawServers.length > MAX_SERVERS) fail();
  if (typeof relayOnly !== "boolean") fail();

  const iceServers = [];
  let turn = false;
  let urlCount = 0;
  for (const entry of rawServers) {
    const copied = copyServer(entry);
    iceServers.push(copied.server);
    if (copied.turn) turn = true;
    urlCount += copied.count;
    if (urlCount > MAX_URLS * MAX_SERVERS) fail();
  }
  checkExpiry(value.expiresAt, now, turn);
  if (relayOnly && !turn) fail();
  return { iceServers, relayOnly };
}
