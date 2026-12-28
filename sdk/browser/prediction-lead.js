// Estimate how many ticks an input takes to apply after send.
// The send stores the committed tick. A new ACK measures application tick
// minus that send tick, so a later target is included in the sample.
// Lead starts at 2, then follows a median-robust EWMA in 1..16.
// Pending sends and the sample window stay inside 64 entries. No timers.

const CAPACITY = 64;
const MIN_STEPS = 1;
const MAX_STEPS = 16;
const INITIAL_STEPS = 2;
const WINDOW = 16;
const ALPHA = 1 / 4;

const isInt = (n) => Number.isSafeInteger(n);
const isSeq = (n) => isInt(n) && n >= 1;
const isTick = (n) => isInt(n) && n >= 0;

function clampSteps(n) {
  if (n < MIN_STEPS) return MIN_STEPS;
  if (n > MAX_STEPS) return MAX_STEPS;
  return n;
}

function median(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  const mid = sorted.length >> 1;
  if (sorted.length % 2) return sorted[mid];
  return (sorted[mid - 1] + sorted[mid]) / 2;
}

export class PredictionLead {
  #pending = new Map();
  #order = [];
  #samples = [];
  #ewma = INITIAL_STEPS;
  #steps = INITIAL_STEPS;
  #ack = 0;

  sent(seq, tick) {
    if (!isSeq(seq) || !isTick(tick) || seq <= this.#ack) return;
    if (this.#pending.has(seq)) {
      this.#pending.set(seq, tick);
      return;
    }
    while (this.#pending.size >= CAPACITY) {
      const oldest = this.#order.shift();
      this.#pending.delete(oldest);
    }
    this.#pending.set(seq, tick);
    this.#order.push(seq);
  }

  accepted(seq, tick) {
    if (!isSeq(seq) || !isTick(tick) || seq <= this.#ack) return;
    const sentTick = this.#pending.get(seq);
    if (sentTick === undefined) return;
    this.#ack = seq;
    this.#pending.delete(seq);
    this.#order = this.#order.filter((id) => id !== seq);
    const sample = clampSteps(tick - sentTick);
    this.#samples.push(sample);
    if (this.#samples.length > WINDOW) this.#samples.shift();
    const robust = median(this.#samples);
    this.#ewma += ALPHA * (robust - this.#ewma);
    this.#steps = clampSteps(Math.round(this.#ewma));
  }

  get steps() {
    return this.#steps;
  }
}
