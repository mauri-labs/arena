import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { rendezvousBroker } from "./rendezvous-broker.js";

const TICKET = "123e4567-e89b-42d3-a456-426614174000";
const OTHER = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
const AUTH_MS = 8000;
const PREGAME_MS = 5 * 60 * 1000;
const LIFE_MS = 35 * 60 * 1000;

function ascii(text) {
  const out = new Uint8Array(text.length);
  for (let i = 0; i < text.length; i++) out[i] = text.charCodeAt(i);
  return out;
}

function frame(kind, slot, payload) {
  const body = payload == null
    ? new Uint8Array(0)
    : payload instanceof Uint8Array
      ? payload
      : ascii(String(payload));
  const out = new Uint8Array(2 + body.length);
  out[0] = kind;
  out[1] = slot;
  out.set(body, 2);
  return out;
}

function auth(kind, count, ticket = TICKET) {
  return frame(kind, 0, count + "." + ticket);
}

function peer({ sendOk = () => true } = {}) {
  const sent = [];
  let closed = 0;
  let open = true;
  const hooks = {
    send(bytes) {
      if (!open) return false;
      sent.push(bytes instanceof Uint8Array ? bytes.slice() : bytes);
      return sendOk();
    },
    close() {
      if (!open) return;
      open = false;
      closed += 1;
    },
  };
  return {
    hooks,
    sent,
    get closed() { return closed; },
    frames() {
      return sent.map((bytes) => [bytes[0], bytes[1], bytes.slice(2)]);
    },
  };
}

function broker(onEnd) {
  const ended = [];
  const api = rendezvousBroker({
    onEnd: onEnd || (() => { ended.push(true); }),
  });
  return { api, ended };
}

function connect(api, opts) {
  const client = peer(opts);
  client.conn = api.attach(client.hooks);
  return client;
}

function sameFrame(got, kind, slot, payload) {
  assert.equal(got[0], kind);
  assert.equal(got[1], slot);
  const body = payload == null
    ? new Uint8Array(0)
    : payload instanceof Uint8Array
      ? payload
      : ascii(String(payload));
  assert.deepEqual([...got[2]], [...body]);
}

test("exports a framework-free broker with attach and stop", () => {
  const api = rendezvousBroker();
  assert.equal(typeof api.attach, "function");
  assert.equal(typeof api.stop, "function");
  assert.throws(() => rendezvousBroker({ onEnd: 1 }), TypeError);
  assert.throws(() => api.attach({}), TypeError);
});

test("creator receives [3,0]; guest accept notifies host then guest", () => {
  const { api, ended } = broker();
  const host = connect(api);
  host.conn.receive(auth(1, 2));
  assert.equal(host.sent.length, 1);
  sameFrame(host.frames()[0], 3, 0);
  const guest = connect(api);
  guest.conn.receive(auth(2, 2));
  assert.equal(host.sent.length, 2);
  sameFrame(host.frames()[1], 3, 1);
  assert.equal(guest.sent.length, 1);
  sameFrame(guest.frames()[0], 3, 1);
  assert.deepEqual(ended, []);
  api.stop();
});

test("only the creator creates; invalid first guest cannot reserve the room", () => {
  const { api } = broker();
  const early = connect(api);
  early.conn.receive(auth(2, 2));
  assert.equal(early.closed, 1);
  const bad = connect(api);
  bad.conn.receive(auth(2, 2, "not-a-ticket"));
  assert.equal(bad.closed, 1);
  const host = connect(api);
  host.conn.receive(auth(1, 2));
  sameFrame(host.frames()[0], 3, 0);
  const guest = connect(api);
  guest.conn.receive(auth(2, 2));
  sameFrame(guest.frames()[0], 3, 1);
  const second = connect(api);
  second.conn.receive(auth(1, 2));
  assert.equal(second.closed, 1);
  api.stop();
});

test("rejects malformed auth, mismatched count, uppercase uuid and extra payload", () => {
  const { api } = broker();
  const host = connect(api);
  host.conn.receive(auth(1, 2));
  const cases = [
    auth(2, 3),
    auth(2, 2, TICKET.toUpperCase()),
    frame(2, 1, "2." + TICKET),
    frame(2, 0, "2." + TICKET + "x"),
    frame(1, 0, "2." + TICKET),
    ascii("2." + TICKET),
    frame(2, 0, "9." + TICKET),
  ];
  for (const bytes of cases) {
    const guest = connect(api);
    guest.conn.receive(bytes);
    assert.equal(guest.closed, 1);
  }
  api.stop();
});

test("forwards opaque match and signaling frames and blocks guest crosstalk", () => {
  const { api } = broker();
  const host = connect(api);
  host.conn.receive(auth(1, 3));
  const a = connect(api);
  a.conn.receive(auth(2, 3));
  const b = connect(api);
  b.conn.receive(auth(2, 3));
  sameFrame(a.frames()[0], 3, 1);
  sameFrame(b.frames()[0], 3, 2);

  const match = Uint8Array.of(9, 8, 7, 6);
  const signal = ascii("rtc:offer");
  host.conn.receive(frame(4, 1, match));
  host.conn.receive(frame(5, 2, signal));
  sameFrame(a.frames()[1], 4, 1, match);
  sameFrame(b.frames()[1], 5, 2, signal);

  a.conn.receive(frame(4, 1, match));
  a.conn.receive(frame(5, 0, signal));
  sameFrame(host.frames()[3], 4, 1, match);
  sameFrame(host.frames()[4], 5, 1, signal);

  const beforeB = b.sent.length;
  a.conn.receive(frame(4, 2, match));
  assert.equal(a.closed, 1);
  assert.equal(b.sent.length, beforeB);
  sameFrame(host.frames()[5], 6, 1);

  const huge = new Uint8Array(16385);
  host.conn.receive(frame(4, 2, huge));
  assert.equal(host.closed, 1);
  api.stop();
});

test("accepts max 16384 payloads and copies forwarded bytes", () => {
  const { api } = broker();
  const host = connect(api);
  host.conn.receive(auth(1, 2));
  const guest = connect(api);
  guest.conn.receive(auth(2, 2));
  const payload = new Uint8Array(16384);
  payload[0] = 42;
  payload[16383] = 7;
  const outbound = frame(4, 1, payload);
  host.conn.receive(outbound);
  outbound[2] = 99;
  sameFrame(guest.frames()[1], 4, 1, payload);
  api.stop();
});

test("[6,slot] closes a guest and notifies the counterpart; host loss ends the room", () => {
  const { api, ended } = broker();
  const host = connect(api);
  host.conn.receive(auth(1, 2));
  const guest = connect(api);
  guest.conn.receive(auth(2, 2));

  host.conn.receive(frame(6, 1));
  assert.equal(guest.closed, 1);
  sameFrame(guest.frames()[1], 6, 1);
  assert.equal(host.closed, 0);

  const again = connect(api);
  again.conn.receive(auth(2, 2));
  sameFrame(again.frames()[0], 3, 1);
  again.conn.receive(frame(6, 1));
  assert.equal(again.closed, 1);
  sameFrame(host.frames().at(-1), 6, 1);

  const last = connect(api);
  last.conn.receive(auth(2, 2));
  host.conn.detach();
  assert.equal(last.closed, 1);
  assert.deepEqual(ended, [true]);
  api.stop();
  assert.deepEqual(ended, [true]);
});

test("host [7,0] seals admission; later guests are rejected", () => {
  const { api, ended } = broker();
  const host = connect(api);
  host.conn.receive(auth(1, 2));
  host.conn.receive(frame(7, 0));
  const guest = connect(api);
  guest.conn.receive(auth(2, 2));
  assert.equal(guest.closed, 1);
  assert.equal(host.closed, 0);
  assert.deepEqual(ended, []);
  api.stop();
});

test("caps sockets at 16 and expires unauthenticated attaches after 8s", (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { api } = broker();
  const held = [];
  for (let i = 0; i < 16; i++) held.push(connect(api));
  const extra = connect(api);
  assert.equal(extra.closed, 1);
  t.mock.timers.tick(AUTH_MS - 1);
  assert.equal(held[0].closed, 0);
  t.mock.timers.tick(1);
  assert.equal(held[0].closed, 1);
  api.stop();
});

test("ends an unsealed room after 5 minutes and any room after 35 minutes", (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const first = broker();
  const host = connect(first.api);
  host.conn.receive(auth(1, 2));
  t.mock.timers.tick(PREGAME_MS - 1);
  assert.equal(host.closed, 0);
  t.mock.timers.tick(1);
  assert.equal(host.closed, 1);
  assert.deepEqual(first.ended, [true]);

  const second = broker();
  const sealed = connect(second.api);
  sealed.conn.receive(auth(1, 2));
  sealed.conn.receive(frame(7, 0));
  t.mock.timers.tick(PREGAME_MS);
  assert.equal(sealed.closed, 0);
  t.mock.timers.tick(LIFE_MS - PREGAME_MS);
  assert.equal(sealed.closed, 1);
  assert.deepEqual(second.ended, [true]);
  first.api.stop();
  second.api.stop();
});

test("rate-limits guests, isolates rooms, and calls onEnd once per room", () => {
  const { api, ended } = broker();
  const hostA = connect(api);
  hostA.conn.receive(auth(1, 2, TICKET));
  const guestA = connect(api);
  guestA.conn.receive(auth(2, 2, TICKET));
  const hostB = connect(api);
  hostB.conn.receive(auth(1, 2, OTHER));
  const guestB = connect(api);
  guestB.conn.receive(auth(2, 2, OTHER));
  hostA.conn.receive(frame(4, 1, Uint8Array.of(1)));
  assert.equal(guestB.sent.length, 1);
  sameFrame(guestA.frames()[1], 4, 1, Uint8Array.of(1));

  for (let i = 0; i < 180 && !guestA.closed; i++) {
    guestA.conn.receive(frame(5, 1, ascii("x")));
  }
  assert.equal(guestA.closed, 1);
  assert.equal(hostB.closed, 0);

  hostA.conn.detach();
  hostB.conn.detach();
  assert.deepEqual(ended, [true, true]);
  api.stop();
  assert.deepEqual(ended, [true, true]);
});

test("send failure on a guest drops that guest; host send failure ends the room", () => {
  const { api, ended } = broker();
  let writable = true; const host = connect(api, { sendOk: () => writable });
  host.conn.receive(auth(1, 2));
  const guest = connect(api, { sendOk: () => false });
  guest.conn.receive(auth(2, 2));
  assert.equal(guest.closed, 1);
  sameFrame(host.frames().at(-1), 6, 1);

  const live = connect(api);
  live.conn.receive(auth(2, 2));
  sameFrame(live.frames()[0], 3, 1);
  writable = false;
  live.conn.receive(frame(4, 1, Uint8Array.of(1)));
  assert.equal(host.closed, 1);
  assert.equal(live.closed, 1);
  assert.deepEqual(ended, [true]);
  api.stop();
});

test("accepts ArrayBuffer frames and keeps sealed rooms relaying", () => {
  const { api, ended } = broker();
  const host = connect(api);
  host.conn.receive(auth(1, 2).buffer);
  sameFrame(host.frames()[0], 3, 0);
  const guest = connect(api);
  guest.conn.receive(auth(2, 2).buffer);
  sameFrame(guest.frames()[0], 3, 1);
  host.conn.receive(frame(7, 0));
  const payload = Uint8Array.of(1, 2, 3, 0, 255);
  host.conn.receive(frame(4, 1, payload).buffer);
  sameFrame(guest.frames()[1], 4, 1, payload);
  guest.conn.receive(frame(5, 1, ascii("rtc:ice")));
  sameFrame(host.frames().at(-1), 5, 1, ascii("rtc:ice"));
  const late = connect(api);
  late.conn.receive(auth(2, 2));
  assert.equal(late.closed, 1);
  assert.equal(host.closed, 0);
  assert.deepEqual(ended, []);
  api.stop();
});

test("allocates slots through count-1 and ignores a vacated in-range host target", () => {
  const { api } = broker();
  const host = connect(api);
  host.conn.receive(auth(1, 8));
  const guests = [];
  for (let i = 0; i < 7; i++) {
    const guest = connect(api);
    guest.conn.receive(auth(2, 8));
    sameFrame(guest.frames()[0], 3, i + 1);
    guests.push(guest);
  }
  const extra = connect(api);
  extra.conn.receive(auth(2, 8));
  assert.equal(extra.closed, 1);
  guests[0].conn.detach();
  sameFrame(host.frames().at(-1), 6, 1);
  host.conn.receive(frame(4, 1, Uint8Array.of(9)));
  assert.equal(host.closed, 0);
  const replacement = connect(api);
  replacement.conn.receive(auth(2, 8));
  sameFrame(replacement.frames()[0], 3, 1);
  api.stop();
});

test("guest detach notifies the host and source stays framework-free", () => {
  const { api, ended } = broker();
  const host = connect(api);
  host.conn.receive(auth(1, 2));
  const guest = connect(api);
  guest.conn.receive(auth(2, 2));
  guest.conn.detach();
  assert.equal(guest.closed, 0);
  sameFrame(host.frames().at(-1), 6, 1);
  assert.equal(host.closed, 0);
  host.conn.detach();
  assert.deepEqual(ended, [true]);
  const source = readFileSync(new URL("./rendezvous-broker.js", import.meta.url), "utf8");
  assert.equal(/\bimport\b|\bconsole\.|\bsetInterval\b/.test(source), false);
  api.stop();
  assert.deepEqual(ended, [true]);
});
