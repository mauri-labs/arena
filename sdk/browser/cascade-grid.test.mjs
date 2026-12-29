import assert from "node:assert/strict";
import test from "node:test";
import { CASCADE_MESH, cascadeGridMesh } from "./cascade-grid.js";
import { makeReport } from "./grid-election.js";
import { GRID_SCHEMA } from "./grid.js";
import { WireCodec } from "./match-v1.js";
import { peerRoom } from "./peer-room.js";

const COUNT = 3;
const axes = Array(4 * COUNT).fill(0);
const state = tick => ({ type: "state", tick, seq: tick, view: { axes } });

function fixture(seat, steps = 0) {
  const pending = new Map(), sent = [], boot = [], generations = [], frames = [], failures = [];
  const codec = new WireCodec();
  codec.schema = GRID_SCHEMA;
  const signal = text => ({ type: "signal", signal: text });
  const history = new Map(Array.from({ length: steps }, (_, i) => [i + 1, axes]));
  let edge, sealed = 0, frozen = 0, timer = 0;
  const mesh = cascadeGridMesh({ seat, count: COUNT, iceServers: [],
    bootstrap: text => !!boot.push(text),
    encode: packet => codec.encode(packet), decode: bytes => codec.decode(bytes),
    snapshot: () => ({ tick: steps, history, digests: new Map() }),
    schedule(fn, delay) { pending.set(++timer, { fn, delay }); return timer; },
    cancel(id) { pending.delete(id); },
    freeze() { frozen++; }, activate: next => generations.push(next),
    frame: (from, message) => frames.push([from, message]),
    sealed() { sealed++; }, failed: active => failures.push(active),
    link(options) {
      edge = options;
      return {
        start() { edge.onOpen(); }, close() { edge.onClose(); }, drop() {}, receive() {},
        send(to, bytes, latest) { return !!sent.push({ to, packet: codec.decode(bytes), latest }); },
      };
    },
  });
  mesh.start();
  return { mesh, sent, boot, generations, frames, failures, pending, signal,
    receive(from, packet) { edge.onFrame(from, codec.encode(packet), false); },
    drop(from) { edge.onDrop(from); },
    get sealed() { return sealed; }, get frozen() { return frozen; },
  };
}

test("cascade creator commits the roster and seals only after all mesh acknowledgements", () => {
  const host = fixture(0);
  host.mesh.signal("ready", 2);
  assert.deepEqual(host.sent, []);
  host.mesh.signal("ready", 1);
  assert.deepEqual(host.sent.map(value => [value.to, value.packet.signal]), [
    [1, CASCADE_MESH + "commit"], [2, CASCADE_MESH + "commit"],
  ]);
  assert.equal(host.generations[0].owner, 0);
  assert.equal(host.generations[0].generation, 1);
  assert.equal(host.sealed, 0);
  host.receive(2, host.signal(CASCADE_MESH + "ack"));
  assert.equal(host.sealed, 0);
  host.receive(1, host.signal(CASCADE_MESH + "ack"));
  host.receive(1, host.signal(CASCADE_MESH + "ack"));
  assert.equal(host.sealed, 1);
  host.mesh.close();
  assert.equal(host.pending.size, 0);
});

test("cascade guest replays a survivor's missing rows and fences frames behind the vote", () => {
  const guest = fixture(2, 2);
  assert.deepEqual(guest.boot, [CASCADE_MESH + "ready"]);
  guest.receive(1, guest.signal(CASCADE_MESH + "commit"));
  assert.equal(guest.generations.length, 0);
  guest.receive(0, guest.signal(CASCADE_MESH + "commit"));
  assert.deepEqual(guest.sent.map(value => [value.to, value.packet.signal]), [[0, CASCADE_MESH + "ack"]]);

  const report = makeReport({ tick: 3, history: new Map([[1, axes], [2, axes], [3, axes]]),
    digests: new Map(), count: COUNT });
  guest.receive(1, guest.signal("vote:6:" + report));
  guest.receive(1, state(4));
  assert.deepEqual(guest.frames, []);
  guest.drop(0);
  assert.equal(guest.frozen, 1);
  assert.deepEqual(guest.generations[1], { owner: 1, generation: 2, tick: 3, members: 6,
    rows: new Map([[3, axes]]) });
  guest.receive(0, state(5));
  assert.deepEqual(guest.frames, [[1, { ...state(4), matchId: undefined }]]);
  assert.match(guest.sent.at(-1).packet.signal, /^vote:6:2:/);
  assert.deepEqual(guest.failures, []);
  guest.mesh.close();
  assert.equal(guest.pending.size, 0);
});

test("cascade cannot elect a local minority after losing the creator and other survivor", () => {
  const guest = fixture(2);
  guest.receive(0, guest.signal(CASCADE_MESH + "commit"));
  guest.drop(0);
  guest.drop(1);
  assert.equal(guest.generations.length, 1);
  assert.deepEqual(guest.failures, [true]);
  assert.equal(guest.pending.size, 0);
});

test("cascade admission advertises revision two and binds bootstrap metadata to admitted seats", t => {
  const tickets = ["creator", "guest-one", "guest-two"];
  const room = peerRoom({ count: COUNT, release: "v1", room: "test", tickets,
    cascadeMode: () => "wan" });
  t.after(() => room.stop());
  const players = tickets.map((ticket, seat) => {
    const codec = new WireCodec();
    const inbox = [];
    const conn = room.attach({ local: seat === 0, close() {}, send: bytes => inbox.push(codec.decode(bytes)) });
    const send = packet => conn.receive(codec.encode(packet));
    send({ type: "auth", ticket, protocol: 1 });
    assert.equal(inbox.at(-1).seq, 1);
    return { inbox, send, control: (signal, fields) => send({ type: "signal", signal, ...fields }) };
  });
  const [creator, first, second] = players;
  for (const player of players) player.control("peer", { tick: 2 });
  for (const player of players) assert.equal(player.inbox.at(-1).signal, CASCADE_MESH + "start:wan");

  first.control(CASCADE_MESH + "edge:2:rtc:offer:sdp", { seat: 0 });
  assert.equal(second.inbox.at(-1).signal, CASCADE_MESH + "edge:1:rtc:offer:sdp");
  first.control(CASCADE_MESH + "ready", { seat: 2 });
  assert.equal(creator.inbox.at(-1).seat, 1);
  first.send({ type: "input", seq: 1, payload: { steer: 12, gas: 250, brake: 0, hand: 0 } });
  assert.deepEqual(creator.inbox.at(-1), { type: "signal", signal: CASCADE_MESH + "input", matchId: "test",
    seat: 1, seq: 1, view: { axes: [12, 250, 0, 0] } });

  creator.control(CASCADE_MESH + "committing");
  second.control(CASCADE_MESH + "abort");
  for (const player of players) assert(!player.inbox.some(packet => packet.signal === CASCADE_MESH + "abort"));
});
