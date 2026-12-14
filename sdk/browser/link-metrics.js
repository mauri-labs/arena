// Summarize recent link samples without mutating the caller's array.
export function measureLink(samples, good) {
  const n = samples.length
  if (n >= 2 && samples[n - 2] === null && samples[n - 1] === null) return null

  const finite = []
  let nonfinite = false
  for (const sample of samples) {
    if (Number.isFinite(sample)) finite.push(sample)
    else nonfinite = true
  }
  if (finite.length === 0) return null

  finite.sort((a, b) => a - b)
  const lo = (finite.length - 1) >> 1
  const hi = finite.length >> 1
  const median = Math.round((finite[lo] + finite[hi]) / 2)
  const limit = Math.max(good, median * 1.6)
  let above = 0
  for (const sample of samples) if (sample > limit) above++
  return {median, unstable: nonfinite || above >= 2}
}

// Observe transport latency only. Return a cancellation function.
export function monitorLink(url, onSamples, onReset = () => {}) {
  const samples = [];
  let timer,
    active,
    closed = false,
    warm = false;
  async function probe() {
    if (closed || document.hidden || active) return;
    const controller = new AbortController();
    active = controller;
    const deadline = setTimeout(() => controller.abort(), 3000);
    const start = performance.now();
    let ms = null;
    try {
      // The cross-origin gateway may return an opaque response. Only measure
      // transport time, never claim that the match service authenticated us.
      const r = await fetch(url, {
        method: 'HEAD',
        mode: 'no-cors',
        credentials: 'omit',
        cache: 'no-store',
        signal: controller.signal,
      });
      if (r.ok || r.type === 'opaque') ms = performance.now() - start;
    } catch {
    } finally {
      clearTimeout(deadline);
    }
    if (active !== controller || closed) return;
    active = undefined;
    // Exclude DNS/TLS setup from the rolling window.
    if (warm || ms === null) samples.push(ms);
    warm = true;
    if (samples.length > 7) samples.shift();
    if (samples.length >= 2) {
      onSamples(samples.slice());
    }
    timer = setTimeout(probe, samples.length < 3 ? 350 : 5000);
  }
  function pause() {
    clearTimeout(timer);
    active?.abort();
    active = undefined;
  }
  function visibility() {
    pause();
    if (!document.hidden) {
      samples.length = 0;
      warm = false;
      onReset();
      probe();
    }
  }
  document.addEventListener('visibilitychange', visibility);
  probe();
  return () => {
    closed = true;
    pause();
    document.removeEventListener('visibilitychange', visibility);
  };
}
