// Per-seat input queues for predicted simulation. Each seat keeps a bounded
// window, applies at most one due command per consume, and holds the last
// payload so short taps survive a later empty tick. No timers or polling.

const MIN_PLAYERS = 2;
const MAX_PLAYERS = 64;
const LOOKAHEAD = 24;

const isInt = (n) => Number.isSafeInteger(n);
const isTick = (n) => isInt(n) && n >= 0;
const isSeq = (n) => isInt(n) && n >= 1;

function sameValue(a, b) {
  if (Object.is(a, b)) return true;
  if (a == null || b == null || typeof a !== "object" || typeof b !== "object")
    return false;
  if (a instanceof Uint8Array || b instanceof Uint8Array) {
    if (!(a instanceof Uint8Array) || !(b instanceof Uint8Array) || a.length !== b.length)
      return false;
    for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
    return true;
  }
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) if (!sameValue(a[i], b[i])) return false;
    return true;
  }
  const keys = Object.keys(a);
  if (keys.length !== Object.keys(b).length) return false;
  for (const key of keys) {
    if (!Object.hasOwn(b, key) || !sameValue(a[key], b[key])) return false;
  }
  return true;
}

function sameInput(entry, target, payload) {
  return entry.target === target && sameValue(entry.payload, payload);
}

export class InputTimeline {
  #generation;
  #capacity;
  #acks;
  #held;
  #queues;

  constructor({ players, generation, capacity = 32 } = {}) {
    if (
      !isInt(players) ||
      players < MIN_PLAYERS ||
      players > MAX_PLAYERS ||
      !isInt(generation) ||
      generation < 1 ||
      !isInt(capacity) ||
      capacity < 1
    ) {
      throw TypeError("Invalid InputTimeline");
    }
    this.players = players;
    this.#generation = generation;
    this.#capacity = capacity;
    this.#acks = new Array(players).fill(0);
    this.#held = new Array(players).fill(undefined);
    this.#queues = Array.from({ length: players }, () => new Map());
  }

  get generation() {
    return this.#generation;
  }

  get capacity() {
    return this.#capacity;
  }

  push(input, tick) {
    if (!input || typeof input !== "object") return false;
    const { seat, generation, seq, target, payload } = input;
    if (
      !isInt(seat) ||
      seat < 0 ||
      seat >= this.players ||
      generation !== this.#generation ||
      !isSeq(seq) ||
      !isTick(target) ||
      !isTick(tick)
    ) {
      return false;
    }

    const ack = this.#acks[seat];
    if (seq <= ack) return true;

    const queue = this.#queues[seat];
    const existing = queue.get(seq);
    if (existing) return sameInput(existing, target, payload);

    if (seq > ack + this.#capacity) return false;
    if (target > tick + LOOKAHEAD) return false;
    if (queue.size >= this.#capacity) return false;

    queue.set(seq, { target, payload });
    return true;
  }

  consume(tick) {
    if (!isTick(tick)) throw RangeError("Invalid tick");
    for (let seat = 0; seat < this.players; seat++) {
      const next = this.#acks[seat] + 1;
      const entry = this.#queues[seat].get(next);
      if (!entry || entry.target > tick) continue;
      this.#queues[seat].delete(next);
      this.#acks[seat] = next;
      this.#held[seat] = entry.payload;
    }
    return { inputs: this.#held.slice(), ack: this.#acks.slice() };
  }
}
