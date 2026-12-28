// One-shot 60 Hz game clock. Delayed wakes catch up at most four ticks;
// further elapsed time is discarded so the next deadline stays on the
// original phase. Timers do not run step() before it is due.

const PERIOD = 1000 / 60;
const CATCH_UP = 4;

export function duelClock(step, {
  now = () => performance.now(),
  schedule = setTimeout,
  cancel = clearTimeout,
} = {}) {
  let timer, running = false, gen = 0, epoch = 0, tick = 0;

  function due() {
    return epoch + (tick + 1) * PERIOD;
  }

  function stop() {
    running = false;
    gen++;
    if (timer !== undefined) {
      cancel(timer);
      timer = undefined;
    }
  }

  function arm(g) {
    if (!running || g !== gen || timer !== undefined) return;
    timer = schedule(() => wake(g), Math.max(0, due() - now()));
  }

  function wake(g) {
    if (g !== gen) return;
    timer = undefined;
    if (!running) return;
    if (now() < due()) {
      arm(g);
      return;
    }
    let n = 0;
    while (running && g === gen && due() <= now()) {
      if (n < CATCH_UP) {
        n++;
        const cont = step();
        if (!running || g !== gen) return;
        if (cont === false) {
          stop();
          return;
        }
        tick++;
      } else {
        tick = Math.max(tick + 1, Math.floor((now() - epoch) / PERIOD));
        break;
      }
    }
    if (running && g === gen) arm(g);
  }

  function start() {
    if (running) return;
    running = true;
    const g = ++gen;
    epoch = now();
    tick = 0;
    arm(g);
  }

  return { start, stop };
}
