// One credentialed invalidation stream. The server sends a snapshot hint after
// subscribing, including on reconnect. Callers fetch authorized state by cursor.
export function eventStream(url, receive, {
  connect = url => new EventSource(url, {withCredentials:true}),
  schedule = setTimeout, cancel = clearTimeout, random = Math.random,
  unavailable = () => {},
} = {}) {
  let source, retry, delay = 1000, running = false
  function drop() {
    const old = source
    source = undefined
    old?.close()
    cancel(retry)
  }
  function lost() {
    drop()
    if (!running) return
    retry = schedule(start, Math.round(delay * (0.8 + random() * 0.4)))
    delay = Math.min(250000, delay * 2)
    unavailable()
  }
  function start() {
    if (running && source) return
    running = true
    cancel(retry)
    try {
      const current = source = connect(url)
      current.onmessage = e => {
        if (source !== current) return
        delay = 1000
        receive(e.data)
      }
      current.onerror = () => { if (source === current) lost() }
    } catch { lost() }
  }
  return {start, stop() {running = false; drop(); delay = 1000}}
}
