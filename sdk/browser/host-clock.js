// Serial driver for openPlayerHost. Inputs must first pass seat admission.
// Turn mode arms no timer without a known deadline. Wall time never supplies
// the realtime simulation delta. Overload is observable, never a skipped tick.
export function drivePlayerHost(host, {
  publish, onError, signal, projectEvery = 1,
  now = () => performance.now(), schedule = setTimeout, cancel = clearTimeout,
} = {}) {
  if (typeof publish !== "function" || !Number.isSafeInteger(projectEvery) || projectEvery < 1)
    throw Error("Invalid host driver");
  const start = now() - host.initial.clockUs / 1000;
  let step = host.initial, stopped = false, timer, active = false, queued = [], size = 0;
  function stop(reason = "Stopped") {
    if (stopped) return;
    stopped = true;
    if (timer !== undefined) cancel(timer);
    queued = [];
    signal?.removeEventListener("abort", revoke);
    host.stop(reason);
  }
  const revoke = () => stop("Revoked");
  function arm() {
    if (stopped || active || timer !== undefined) return;
    const due = host.tickHz ? Math.floor((step.tick + 1) * 1e6 / host.tickHz)
      : queued.length ? step.clockUs
      : step.schedule?.wakeAtMs != null ? step.schedule.wakeAtMs * 1000 : null;
    if (due == null) return;
    const delay = Math.ceil(due / 1000 - (now() - start));
    if (!Number.isSafeInteger(due) || delay > 2147483647) {
      stop("Invalid deadline");
      onError?.(Error("Invalid deadline"));
      return;
    }
    timer = schedule(async () => {
      timer = undefined;
      if (stopped) return;
      active = true;
      const batch = queued;
      queued = [];
      size = 0;
      try {
        const us = host.tickHz ? due : Math.max(due, Math.floor((now() - start) * 1000));
        const prev = step;
        step = await host.step(us, batch, !host.tickHz || (step.tick + 1) % projectEvery === 0);
        if (stopped) return;
        if (step.tick !== prev.tick) await publish(step);
        if (step.terminal.length) return stop("Finished");
        if (!host.tickHz && step.schedule?.wakeAtMs != null &&
            step.schedule.wakeAtMs * 1000 <= step.clockUs) throw Error("Nonadvancing deadline");
      } catch (error) {
        if (!stopped) {
          stop("Host step failed");
          onError?.(error, batch);
        }
      } finally {
        active = false;
        arm();
      }
    }, Math.max(0, delay));
  }
  if (signal?.aborted) revoke();
  else {
    signal?.addEventListener("abort", revoke, {once:true});
    arm();
  }
  return {stop, input(seat, bytes) {
    if (stopped || !Number.isInteger(seat) || seat < 0 || seat >= host.players ||
        !(bytes instanceof Uint8Array) || !bytes.length || bytes.length > 16384 ||
        queued.length >= 128 || size + bytes.length > 262144) return false;
    size += bytes.length;
    queued.push({seat, bytes:new Uint8Array(bytes)});
    if (!host.tickHz && timer !== undefined && queued.length === 1) {
      cancel(timer);
      timer = undefined;
    }
    arm();
    return true;
  }};
}
