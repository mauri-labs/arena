// One instance lives inside one worker. The coordinator binds each seat and
// generation out of band. The guest sees game input only, never a ticket.
import { rulesInstance } from "./local.js";
import { WireCodec } from "./match-v1.js";
import { encode, decode } from "./msgpack.js";

const MAX_IMAGE = 64 << 10, MAX_COMMAND = 16384;
const natural = v => Number.isSafeInteger(v) && v >= 0;
function requireValue(ok, reason) {
  if (!ok) throw Error(reason);
}
const validId = v => typeof v === "string" && v.length > 0 && v.length <= 128;

function validSchedule(s) {
  return s === null || (typeof s?.realtime === "boolean" &&
    (s.wakeAtMs == null || natural(s.wakeAtMs)) &&
    (s.checkpoint === undefined || typeof s.checkpoint === "boolean") &&
    Object.keys(s).every(k => ["realtime", "wakeAtMs", "checkpoint"].includes(k)));
}

export function hostSession(module, options, restore) {
  const { matchId, release, players, generation, wireSchema, tickHz, checkpointSchema,
    config = {}, seed = 1 } = options;
  requireValue(validId(matchId) && validId(release) &&
    natural(players) && players >= 2 && players <= 32 &&
    natural(generation) && generation > 0 && natural(seed) &&
    natural(tickHz) && tickHz <= 240 &&
    natural(checkpointSchema) && checkpointSchema > 0, "Invalid host assignment");
  requireValue(!WebAssembly.Module.imports(module).length, "Host imports unsupported");
  const instance = new WebAssembly.Instance(module);
  for (const fn of ["cabi_realloc", "init", "advance", "view", "save", "restore"]) {
    requireValue(typeof instance.exports[fn] === "function" &&
      (fn === "cabi_realloc" || typeof instance.exports["cabi_post_" + fn] === "function"),
    "Incomplete host ABI");
  }
  const rules = rulesInstance(instance);
  const codecs = Array.from({ length: players }, () => new WireCodec());
  const schema = seat => codecs[seat].encode({ type: "schema", matchId, release, wireSchema });
  // Bind the release and the complete serialized initialization to this image.
  const init = { matchId, players, seed, config };
  const binding = encode({ init, release, tickHz, checkpointSchema, wireSchema }, { maxBytes: 65536 });
  let tick = 0, clockUs = 0, cursors = Array(players).fill(0);
  let stopped = false, schedule = null;
  if (restore) {
    const { bytes, fromGeneration } = restore;
    requireValue(bytes instanceof Uint8Array && bytes.length <= MAX_IMAGE &&
      natural(fromGeneration) && fromGeneration > 0 && fromGeneration < generation, "Invalid takeover");
    const s = decode(bytes);
    requireValue(s?.generation === fromGeneration &&
      s.binding instanceof Uint8Array && binding.length === s.binding.length &&
      binding.every((v, i) => v === s.binding[i]) &&
      natural(s.tick) && natural(s.clockUs) && Array.isArray(s.cursors) &&
      validSchedule(s.schedule) && (!tickHz || s.clockUs === Math.floor(s.tick * 1e6 / tickHz)) &&
      s.cursors.length === players && s.cursors.every(natural), "Incompatible checkpoint");
    rules.restore(s.state);
    ({ tick, clockUs, cursors, schedule } = s);
  } else {
    rules.init(init);
  }

  function baseline(seat) {
    requireValue(natural(seat) && seat < players && !stopped, "Invalid seat");
    return [schema(seat), view(seat)];
  }
  function view(seat) {
    const packet = codecs[seat].encode({
      type: "state", tick, processedAck: cursors[seat], view: rules.view(seat),
    });
    requireValue(packet.length <= 65536, "Projection too large");
    return packet;
  }
  function snapshot() {
    requireValue(!stopped, "Host stopped");
    return encode({ binding, generation, tick, clockUs, cursors, schedule, state: rules.save() },
      { maxBytes: MAX_IMAGE });
  }
  function step(nowUs, commands = [], project = true) {
    requireValue(!stopped && natural(nowUs) && nowUs >= clockUs &&
      Number.isSafeInteger((tick + 1) * 1e6) &&
      (!tickHz || nowUs === Math.floor((tick + 1) * 1e6 / tickHz)), "Invalid step");
    requireValue(Array.isArray(commands) && commands.length <= 128, "Command budget exceeded");
    const next = cursors.slice(), events = [];
    let size = 0;
    for (const { seat, bytes, online } of commands) {
      requireValue(natural(seat) && seat < players, "Invalid seat");
      if (typeof online === "boolean" && bytes === undefined) {
        events.push({ type: "presence", seat, online });
        continue;
      }
      requireValue(bytes instanceof Uint8Array && bytes.length <= MAX_COMMAND &&
        (size += bytes.length) <= 256 * 1024, "Input budget exceeded");
      // Never let a forged inbound schema mutate an outbound codec.
      const reader = new WireCodec();
      reader.schema = wireSchema;
      const f = reader.decode(bytes);
      requireValue(f.type === "input" && natural(f.seq) && f.seq > 0 && f.payload &&
        (f.matchId === undefined || f.matchId === matchId) &&
        Object.keys(f).every(k => ["type","seq","payload","matchId"].includes(k)), "Invalid input");
      if (f.seq <= next[seat]) continue;
      requireValue(f.seq === next[seat] + 1, "Sequence gap");
      events.push({ type: "input", seat, seq: f.seq, payload: f.payload });
      next[seat] = f.seq;
    }
    const due = schedule?.wakeAtMs != null && Math.floor(nowUs / 1000) >= schedule.wakeAtMs;
    if (due) events.unshift({type:"timer"});
    if (!tickHz && !events.length) {
      return { generation, tick, clockUs, frames: [], terminal: [], schedule, cursors: cursors.slice() };
    }
    // A failed projection or guest trap may have mutated state. Poison this instance.
    stopped = true;
    const output = rules.advance(Math.floor(nowUs / 1000), tickHz ? nowUs - clockUs : 0, events);
    if (output && Object.hasOwn(output, "$arena")) {
      requireValue(output.$arena != null, "Invalid schedule");
      schedule = output.$arena;
    } else {
      schedule = output == null && !due ? schedule : null;
    }
    requireValue(validSchedule(schedule), "Invalid schedule");
    const result = output?.$arena ? null : output;
    tick++;
    clockUs = nowUs;
    cursors = next;
    const frames = project || result != null ? codecs.map((_, seat) => view(seat)) : [];
    const terminal = result == null ? [] : codecs.map(c =>
      c.encode({ type: "finished", status: "finished", result }));
    requireValue(terminal.every(packet => packet.length <= 65536), "Result too large");
    stopped = result != null;
    return { generation, tick, clockUs, frames, terminal, schedule, cursors: cursors.slice() };
  }
  return { baseline, snapshot, step, open: () => codecs.map((_, seat) => baseline(seat)),
    get stopped() { return stopped; }, get tick() { return tick; }, get clockUs() { return clockUs; }, get schedule() { return schedule; } };
}
