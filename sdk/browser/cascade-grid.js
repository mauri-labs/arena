import { electGrid, makeReport } from "./grid-election.js";
import { gridStar } from "./grid-star.js";

export const CASCADE_MESH = "cascade:mesh:";
const FORMATION_MS = 9000, KEEPALIVE_MS = 500, PEER_MS = 2000, OWNER_MS = 1600;
const ELECTION_MS = 3000, MAX_CUTOVER = 64, MAX_TICK = 108000;

// The admission star relays ICE until the reliable mesh commits. In the
// committed mesh, each reliable edge orders the old authority's frames, the
// election vote, and the new generation's frames.
export function cascadeGridMesh({ seat, count, iceServers, bootstrap, encode, decode,
  snapshot, freeze, activate, frame, failed, sealed, link = gridStar,
  now = () => performance.now(), schedule = setTimeout, cancel = clearTimeout }) {
  const full = (1 << count) - 1, self = 1 << seat;
  const peers = Array.from({ length: count }, (_, i) => i).filter(i => i !== seat);
  const votes = new Map(), liveness = new Map(), cutover = [];
  let ready = 0, acknowledged = 0, live = full, committed = 0, owner = 0, generation = 1;
  let ended = false, open = false, formation, heartbeat, election;
  const mesh = link({ seat, count, owner, iceServers, mesh: true,
    sendSignal(to, signal) {
      if (committed) return true;
      return signal === "rtc:ice:" || bootstrap(CASCADE_MESH + "edge:" + to + ":" + signal);
    },
    onOpen() {
      if (ended) return;
      open = true;
      for (const peer of peers) activity(peer);
      heartbeat = schedule(pulse, KEEPALIVE_MS);
      if (seat === 0) {
        ready |= self;
        commit();
      } else if (!bootstrap(CASCADE_MESH + "ready")) fail();
    },
    onClose: fail, onDrop: dropped, onFrame: receive,
  });

  function close() {
    if (ended) return;
    ended = true;
    for (const timer of [formation, heartbeat, election]) {
      if (timer !== undefined) cancel(timer);
    }
    for (const lease of liveness.values()) cancel(lease.timer);
    mesh.close();
  }

  function fail() {
    if (ended) return;
    close();
    failed(committed !== 0);
  }

  function activity(from) {
    const deadline = now() + (from === owner ? OWNER_MS : PEER_MS);
    const current = liveness.get(from);
    if (current && deadline >= current.deadline) {
      current.deadline = deadline;
      return;
    }
    if (current) cancel(current.timer);
    const lease = { deadline, timer: schedule(expire, deadline - now()) };
    liveness.set(from, lease);
    function expire() {
      if (ended || liveness.get(from) !== lease) return;
      const remaining = lease.deadline - now();
      if (remaining > 0) lease.timer = schedule(expire, remaining);
      else dropped(from);
    }
  }

  function pulse() {
    if (ended) return;
    const packet = encode({ type: "signal", signal: "keepalive" });
    for (const peer of peers) if (live & (1 << peer)) mesh.send(peer, packet, true);
    heartbeat = schedule(pulse, KEEPALIVE_MS);
  }

  function control(to, signal) {
    return mesh.send(to, encode({ type: "signal", signal }));
  }

  function commit() {
    if (ended || !open || committed || ready !== full) return;
    for (const peer of peers) if (!control(peer, CASCADE_MESH + "commit")) return fail();
    acknowledged = self;
    enter();
  }

  function enter() {
    committed = live;
    cancel(formation);
    formation = undefined;
    activate({ owner, generation, tick: 0, members: committed, rows: new Map() });
  }

  function dropped(from) {
    if (ended || !(live & (1 << from))) return;
    if (!committed) return fail();
    live &= ~(1 << from);
    mesh.drop(from);
    cancel(liveness.get(from)?.timer);
    liveness.delete(from);
    freeze();
    const remaining = peers.filter(peer => live & (1 << peer));
    const priorCount = 1 + peers.filter(peer => committed & (1 << peer)).length;
    const members = live;
    if (remaining.length === 0 || (remaining.length + 1) * 2 <= priorCount) return fail();
    if (election === undefined) election = schedule(fail, ELECTION_MS);
    let report;
    try { report = makeReport({ ...snapshot(), count }); }
    catch { return fail(); }
    votes.set(seat, { members, report });
    for (const peer of remaining) {
      if (!control(peer, "vote:" + members + ":" + report)) return dropped(peer);
      if (ended || live !== members) return;
    }
    elect();
  }

  function elect() {
    if (ended || live === committed || votes.get(seat)?.members !== live) return;
    const reports = new Map();
    for (const peer of [seat, ...peers]) {
      if (!(live & (1 << peer))) continue;
      const vote = votes.get(peer);
      if (vote?.members !== live) return;
      reports.set(peer, vote.report);
    }
    let result;
    try { result = electGrid({ count, mask: committed, owner, survivors: live, reports }); }
    catch { return fail(); }
    if (result.tick > MAX_TICK) return fail();
    cancel(election);
    election = undefined;
    votes.clear();
    committed = live;
    owner = result.owner;
    for (const peer of peers) if (live & (1 << peer)) activity(peer);
    activate({ ...result, owner, generation: ++generation, members: committed });
    for (const item of cutover.splice(0)) {
      if (item.members === committed) frame(item.from, item.message, false);
    }
  }

  function receive(from, bytes, latest) {
    if (ended || !(live & (1 << from))) return;
    const message = decode(bytes);
    activity(from);
    if (latest) {
      if (committed && message.signal !== "keepalive") frame(from, message, true);
      return;
    }
    if (message.type === "signal" && message.matchId == null) {
      if (message.signal === CASCADE_MESH + "commit" && seat !== 0 && from === 0 && !committed) {
        if (!open) return fail();
        if (!control(0, CASCADE_MESH + "ack")) return fail();
        return enter();
      }
      if (message.signal === CASCADE_MESH + "ack" && seat === 0 && committed === full) {
        const wasSealed = acknowledged === full;
        acknowledged |= 1 << from;
        if (!wasSealed && acknowledged === full) sealed();
        return;
      }
      if (message.signal?.startsWith(CASCADE_MESH)) return;
      const vote = /^vote:([1-9]\d{0,2}):(.{1,8200})$/.exec(message.signal ?? "");
      if (vote) {
        const members = Number(vote[1]);
        if (committed && (members & committed) === members && (members & self) && (members & (1 << from))) {
          votes.set(from, { members, report: vote[2] });
          elect();
        }
        return;
      }
    }
    if (!committed) return;
    if (votes.has(from)) {
      if (cutover.length === MAX_CUTOVER) return fail();
      cutover.push({ from, message, members: votes.get(from).members });
    } else if (live === committed) frame(from, message, false);
  }

  return {
    start() {
      formation = schedule(fail, FORMATION_MS);
      mesh.start();
    },
    signal(message, from) {
      if (ended || committed) return;
      if (message === "abort") return close();
      if (message === "ready" && seat === 0 && peers.includes(from)) {
        ready |= 1 << from;
        return commit();
      }
      const edge = /^edge:([0-7]):(rtc:.+)$/s.exec(message);
      if (edge && peers.includes(Number(edge[1]))) mesh.receive(Number(edge[1]), edge[2]);
    },
    send(to, bytes, latest) {
      if (ended || !committed || live !== committed) return false;
      const ok = mesh.send(to, bytes, latest);
      if (!ok && !latest) dropped(to);
      return ok;
    },
    close,
  };
}
