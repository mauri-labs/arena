// Authenticated signaling envelopes for untrusted multicast. Pair-wise secrets
// stay local. The multicast path sees only a bound topic and opaque packets.

const MAX_ID = 128;
const MIN_COUNT = 2;
const MAX_COUNT = 8;
const MAX_TEXT_BYTES = 15000;
const MAX_PACKET_CHARS = 24576;
const IV_BYTES = 12;
const TAG_BYTES = 16;
const REPLAY_WINDOW = 64;
const MAX_SEQ = Number.MAX_SAFE_INTEGER;
const SECRET = /^[0-9a-f]{64}$/;
const PACKET = /^pe1\.([0-7])\.([0-7])\.([1-9][0-9]{0,15})\.([A-Za-z0-9_-]{16})\.([A-Za-z0-9_-]+)\.([a-f0-9]{32})$/;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

function fail(message) {
  throw TypeError(message);
}

function isId(value) {
  return typeof value === "string" && value.length > 0 && value.length <= MAX_ID &&
    !/[\u0000-\u001f\u007f]/.test(value);
}

function isCount(value) {
  return Number.isSafeInteger(value) && value >= MIN_COUNT && value <= MAX_COUNT;
}

function isSeat(value, count) {
  return Number.isSafeInteger(value) && value >= 0 && value < count;
}

function hex(bytes) {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function fromHex(value) {
  const out = new Uint8Array(32);
  for (let i = 0; i < 32; i++) out[i] = Number.parseInt(value.slice(i * 2, i * 2 + 2), 16);
  return out;
}

function toB64(bytes) {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function fromB64(value) {
  if (typeof value !== "string" || value.length === 0 || value.length % 4 === 1) return null;
  if (!/^[A-Za-z0-9_-]+$/.test(value)) return null;
  const padded = value.replace(/-/g, "+").replace(/_/g, "/") + "===".slice((value.length + 3) % 4);
  let bin;
  try {
    bin = atob(padded);
  } catch {
    return null;
  }
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  if (toB64(out) !== value) return null;
  return out;
}

function printableAscii(value) {
  if (typeof value !== "string" || value.length < 1 || value.length > MAX_PACKET_CHARS) return false;
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code < 0x20 || code > 0x7e) return false;
  }
  return true;
}

function topicInput(room, release, count) {
  return encoder.encode(`peer-envelope-v1|${room.length}|${room}|${release.length}|${release}|${count}`);
}

function aadBytes(topic, room, release, count, from, to, seq) {
  return encoder.encode(
    `pe1|${topic}|${room.length}|${room}|${release.length}|${release}|${count}|${from}|${to}|${seq}`,
  );
}

function copyKeys(keys, count, seat) {
  if (!Array.isArray(keys) || keys.length !== count) fail("Invalid envelope keys");
  const out = new Array(count);
  for (let i = 0; i < count; i++) {
    if (!Object.hasOwn(keys, i)) fail("Invalid envelope keys");
    const value = keys[i];
    if (i === seat) {
      if (value !== "") fail("Invalid envelope keys");
      out[i] = "";
      continue;
    }
    if (value === "") {
      out[i] = "";
      continue;
    }
    if (typeof value !== "string" || !SECRET.test(value)) fail("Invalid envelope keys");
    out[i] = value;
  }
  return out;
}

async function digestTopic(room, release, count) {
  const hash = new Uint8Array(await globalThis.crypto.subtle.digest("SHA-256", topicInput(room, release, count)));
  return hex(hash);
}

async function importAes(secret) {
  return globalThis.crypto.subtle.importKey("raw", fromHex(secret), { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
}

function remember(state, seq) {
  if (seq > state.max) {
    state.seen.add(seq);
    state.max = seq;
    const floor = state.max - REPLAY_WINDOW;
    for (const old of state.seen) {
      if (old <= floor) state.seen.delete(old);
    }
    return true;
  }
  if (seq <= state.max - REPLAY_WINDOW || state.seen.has(seq)) return false;
  state.seen.add(seq);
  return true;
}

export async function peerEnvelope({ room, release, count, seat, keys } = {}) {
  if (!isId(room) || !isId(release) || !isCount(count) || !isSeat(seat, count)) {
    fail("Invalid envelope binding");
  }
  const webcrypto = globalThis.crypto;
  if (!webcrypto?.subtle || typeof webcrypto.getRandomValues !== "function") {
    fail("WebCrypto unavailable");
  }
  const secrets = copyKeys(keys, count, seat);
  const topic = await digestTopic(room, release, count);
  const aes = new Array(count);
  for (let i = 0; i < count; i++) {
    aes[i] = secrets[i] ? await importAes(secrets[i]) : null;
  }
  // Sequence numbers restart with a process, even when its stored pair key survives.
  const instance=hex(crypto.getRandomValues(new Uint8Array(16)));
  const replay=Array.from({ length:count },()=>new Map());
  let nextSeq = 1;
  let opening = Promise.resolve();

  async function seal(to, text) {
    if (!isSeat(to, count) || to === seat || !aes[to]) fail("Invalid envelope counterparty");
    if (typeof text !== "string") fail("Invalid envelope text");
    const plain = encoder.encode(text);
    if (plain.byteLength > MAX_TEXT_BYTES) fail("Invalid envelope text");
    if (nextSeq > MAX_SEQ) fail("Envelope sequence exhausted");
    const seq = nextSeq++;
    const iv = new Uint8Array(IV_BYTES);
    webcrypto.getRandomValues(iv);
    const cipher = new Uint8Array(await webcrypto.subtle.encrypt(
      { name: "AES-GCM", iv, additionalData: aadBytes(topic, room, release, count, seat, to, instance+"."+seq), tagLength: 128 },
      aes[to],
      plain,
    ));
    const packet = `pe1.${seat}.${to}.${seq}.${toB64(iv)}.${toB64(cipher)}.${instance}`;
    if (!printableAscii(packet)) fail("Invalid envelope packet");
    return packet;
  }

  async function openOne(packet) {
    try {
      if (!printableAscii(packet)) return null;
      const match = PACKET.exec(packet);
      if (!match) return null;
      const from = Number(match[1]);
      const to = Number(match[2]);
      const seq = Number(match[3]);
      if (!isSeat(from, count) || !isSeat(to, count) || from === seat || to !== seat) return null;
      if (!Number.isSafeInteger(seq) || seq < 1 || seq > MAX_SEQ) return null;
      if (!aes[from]) return null;
      const iv = fromB64(match[4]);
      const cipher = fromB64(match[5]);
      if (!iv || iv.byteLength !== IV_BYTES || !cipher || cipher.byteLength < TAG_BYTES) return null;
      if (cipher.byteLength > MAX_TEXT_BYTES + TAG_BYTES) return null;
      const plain = new Uint8Array(await webcrypto.subtle.decrypt(
        { name: "AES-GCM", iv, additionalData: aadBytes(topic, room, release, count, from, to, match[6]+"."+seq), tagLength: 128 },
        aes[from],
        cipher,
      ));
      if (plain.byteLength > MAX_TEXT_BYTES) return null;
      const text = decoder.decode(plain);
      const windows=replay[from];
      if (!windows.has(match[6])) {
        if (windows.size>=32) return null;
        windows.set(match[6], {max:0,seen:new Set()});
      }
      if (!remember(windows.get(match[6]), seq)) return null;
      return { from, text };
    } catch {
      return null;
    }
  }

  function open(packet) {
    const run = opening.then(() => openOne(packet), () => openOne(packet));
    opening = run.then(() => {}, () => {});
    return run;
  }

  return { topic, seal, open };
}
