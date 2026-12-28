// Optional, private, two-seat side channel. The authenticated Arena socket
// alone admits the seats and grants or revokes the route.
import { createDuelPeer } from "./duel-peer.js";
import { duelPackets } from "./duel-packets.js";

export function duelRoute({matchId, seat, iceServers, relayOnly, signal, onRoute, onInput, onWork, onStep, onDigest, onResumeKey}) {
  const codec = duelPackets(matchId);
  let peer, timer, opened = false, closed = false;
  let windowStart = performance.now(), frames = 0;
  function close(notify = true) {
    if (closed) return;
    closed = true;
    clearTimeout(timer);
    peer?.close();
    if (notify) signal("relay");
    onRoute(false);
  }
  function receiveFrame(bytes, latest) {
    if (!opened || closed) return;
    const now = performance.now();
    if (now - windowStart >= 1000) { frames = 0; windowStart = now; }
    if (++frames > 200) return close();
    try {
      const msg = codec.decode(bytes);
      if (msg.seat !== 1 - seat) return close();
      if (msg.type === "fast") {
        if (!latest) return close();
        onInput(msg);
      } else if (msg.type === "work") {
        if (latest !== true) return close();
        onWork?.(msg);
      } else {
        if (latest !== false) return close();
        if (msg.type === "input") onInput(msg);
        else if (msg.type === "digest") onDigest?.(msg);
        else if (msg.type === "step") onStep?.(msg);
        else if (msg.type === "resume") {
          if (typeof onResumeKey === "function") onResumeKey(msg.key);
        }
        else return close();
      }
    } catch { close(); }
  }
  function start() {
    if (peer || closed) return;
    try {
      peer = createDuelPeer({
        seat, iceServers, relayOnly,
        authorize: () => !closed,
        signal(text) {
          // Trickle ICE end marker carries no candidate and is local only.
          if (text === "rtc:ice:") return;
          if (closed || !signal(text)) close();
        },
        onFrame: receiveFrame,
        onOpen() {
          if (closed) return;
          clearTimeout(timer);
          opened = true;
          onRoute(true);
        },
        onClose() { close(); },
      });
      timer = setTimeout(() => close(), 5000);
      peer.start().catch(() => close());
    } catch { close(); }
  }
  return {
    start,
    close,
    receive(text) {
      if (closed || !peer) return;
      peer.receive(text).catch(() => close());
    },
    send(record) {
      if (!opened || closed) return false;
      try {
        const latest = record.type === "work" || record.type === "fast";
        if (peer.send(codec.encode({...record, seat}), latest)) return true;
        if (record.type === "fast") return false;
      } catch { /* Only the optional route failed. */ }
      close();
      return false;
    },
  };
}
