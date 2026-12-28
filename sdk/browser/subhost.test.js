import test from 'node:test'
import assert from 'node:assert/strict'
import {createSubhosts} from './subhost.js'

function values(tick, seat) {
  return [tick, seat, tick * 3 + seat]
}

function harness(over = {}) {
  const sent = [], results = [], calls = []
  const compute = over.compute || ((tick, seat) => {
    calls.push([tick, seat])
    return values(tick, seat)
  })
  const send = over.send || (msg => {
    sent.push({tick: msg.tick, seat: msg.seat, value: msg.value.slice()})
    return over.sendOk !== false
  })
  const host = createSubhosts({
    seat: over.seat ?? 0,
    compute,
    send,
    onResult: r => results.push({tick: r.tick, values: r.values.map(v => v.slice()), source: r.source}),
    timeoutMs: over.timeoutMs,
  })
  return {host, sent, results, calls}
}

test('factory validates seat, callbacks and timeout', () => {
  const ok = {seat: 0, compute() { return [1] }, send() { return true }, onResult() {}}
  assert.throws(() => createSubhosts(), TypeError)
  assert.throws(() => createSubhosts({...ok, seat: 2}), TypeError)
  assert.throws(() => createSubhosts({...ok, compute: null}), TypeError)
  assert.throws(() => createSubhosts({...ok, send: null}), TypeError)
  assert.throws(() => createSubhosts({...ok, onResult: null}), TypeError)
  assert.throws(() => createSubhosts({...ok, timeoutMs: 0}), TypeError)
  assert.throws(() => createSubhosts({...ok, timeoutMs: 1.5}), TypeError)
  const host = createSubhosts(ok)
  host.close()
})

test('local mode computes both seats and joins in tick order', () => {
  const {host, results, calls, sent} = harness()
  assert.equal(host.run(1), true)
  assert.equal(host.run(3), true)
  assert.equal(host.run(3), false)
  assert.equal(host.run(2), false)
  assert.deepEqual(calls, [[1, 0], [1, 1], [3, 0], [3, 1]])
  assert.equal(sent.length, 0)
  assert.deepEqual(results, [
    {tick: 1, values: [values(1, 0), values(1, 1)], source: 'local'},
    {tick: 3, values: [values(3, 0), values(3, 1)], source: 'local'},
  ])
  host.close()
})

test('direct mode computes own seat, sends, and accepts only the other seat', () => {
  const {host, results, calls, sent} = harness({seat: 1})
  assert.equal(host.setDirect(true), true)
  assert.equal(host.run(4), true)
  assert.deepEqual(calls, [[4, 1]])
  assert.deepEqual(sent, [{tick: 4, seat: 1, value: values(4, 1)}])
  assert.equal(results.length, 0)
  assert.equal(host.receive({tick: 4, seat: 1, value: values(4, 1)}), false)
  assert.equal(host.receive({tick: 4, seat: 0, value: [1.5]}), false)
  assert.equal(host.receive({tick: 4, seat: 0, value: values(4, 0)}), true)
  assert.equal(host.receive({tick: 4, seat: 0, value: values(4, 0)}), false)
  assert.deepEqual(results, [{tick: 4, values: [values(4, 0), values(4, 1)], source: 'split'}])
  host.close()
})

test('out-of-order peer results join in tick order', () => {
  const {host, results} = harness()
  host.setDirect(true)
  assert.equal(host.run(1), true)
  assert.equal(host.run(2), true)
  assert.equal(host.receive({tick: 2, seat: 1, value: values(2, 1)}), true)
  assert.equal(results.length, 0)
  assert.equal(host.receive({tick: 1, seat: 1, value: values(1, 1)}), true)
  assert.deepEqual(results.map(r => r.tick), [1, 2])
  assert.deepEqual(results.map(r => r.source), ['split', 'split'])
  host.close()
})

test('early peer results are buffered and bounded', () => {
  const {host, results} = harness()
  host.setDirect(true)
  for (let tick = 1; tick <= 8; tick++) {
    assert.equal(host.receive({tick, seat: 1, value: values(tick, 1)}), true)
  }
  assert.equal(host.receive({tick: 9, seat: 1, value: values(9, 1)}), false)
  assert.equal(host.run(1), true)
  assert.deepEqual(results, [{tick: 1, values: [values(1, 0), values(1, 1)], source: 'split'}])
  host.close()
})

test('skipped ticks drop stale early results so the buffer can accept later work', () => {
  const {host, results} = harness()
  host.setDirect(true)
  assert.equal(host.run(1), true)
  for (let tick = 3; tick <= 10; tick++) {
    assert.equal(host.receive({tick, seat: 1, value: values(tick, 1)}), true)
  }
  assert.equal(host.receive({tick: 11, seat: 1, value: values(11, 1)}), false)
  assert.equal(host.run(20), true)
  assert.equal(host.receive({tick: 21, seat: 1, value: values(21, 1)}), true)
  assert.equal(results.length, 0)
  host.close()
})

test('pending jobs stop at 8 and keep earlier callbacks', () => {
  const {host, results, calls} = harness()
  host.setDirect(true)
  for (let tick = 1; tick <= 8; tick++) assert.equal(host.run(tick), true)
  assert.equal(host.run(9), false)
  assert.deepEqual(calls, [[1, 0], [2, 0], [3, 0], [4, 0], [5, 0], [6, 0], [7, 0], [8, 0]])
  assert.equal(results.length, 0)
  for (let tick = 1; tick <= 8; tick++) {
    assert.equal(host.receive({tick, seat: 1, value: values(tick, 1)}), true)
  }
  assert.equal(results.length, 8)
  assert.deepEqual(results.map(r => r.tick), [1, 2, 3, 4, 5, 6, 7, 8])
  assert.equal(host.run(9), true)
  assert.equal(host.receive({tick: 9, seat: 1, value: values(9, 1)}), true)
  assert.equal(results.at(-1).tick, 9)
  host.close()
})

test('send loss recomputes the missing seat locally', () => {
  const {host, results, calls} = harness({sendOk: false})
  host.setDirect(true)
  assert.equal(host.run(5), true)
  assert.deepEqual(calls, [[5, 0], [5, 1]])
  assert.deepEqual(results, [{tick: 5, values: [values(5, 0), values(5, 1)], source: 'fallback'}])
  host.close()
})

test('send throw recomputes the missing seat locally', () => {
  const {host, results, calls} = harness({
    send() { throw new Error('lost') },
  })
  host.setDirect(true)
  assert.equal(host.run(5), true)
  assert.deepEqual(calls, [[5, 0], [5, 1]])
  assert.equal(results[0].source, 'fallback')
  host.close()
})

test('one-shot deadline recomputes the missing seat locally', t => {
  t.mock.timers.enable({apis: ['setTimeout']})
  const {host, results, calls} = harness({timeoutMs: 160})
  host.setDirect(true)
  assert.equal(host.run(6), true)
  assert.deepEqual(calls, [[6, 0]])
  t.mock.timers.tick(159)
  assert.equal(results.length, 0)
  t.mock.timers.tick(1)
  assert.deepEqual(calls, [[6, 0], [6, 1]])
  assert.deepEqual(results, [{tick: 6, values: [values(6, 0), values(6, 1)], source: 'fallback'}])
  assert.equal(host.receive({tick: 6, seat: 1, value: values(6, 1)}), false)
  host.close()
})

test('default deadline is 160ms', t => {
  t.mock.timers.enable({apis: ['setTimeout']})
  const {host, results} = harness()
  host.setDirect(true)
  assert.equal(host.run(6), true)
  t.mock.timers.tick(159)
  assert.equal(results.length, 0)
  t.mock.timers.tick(1)
  assert.equal(results[0].source, 'fallback')
  host.close()
})

test('invalid compute output is rejected and later ticks still run', () => {
  let fail = true
  const {host, results} = harness({
    compute(tick, seat) {
      if (fail && tick === 1) return seat === 0 ? [1] : [2147483648]
      return values(tick, seat)
    },
  })
  assert.equal(host.run(1), false)
  fail = false
  assert.equal(host.run(1), true)
  assert.equal(results[0].source, 'local')
  host.close()
})

test('compute throw is rejected and value bounds are enforced', () => {
  const thrown = harness({
    compute() { throw new Error('bad') },
  })
  assert.equal(thrown.host.run(1), false)
  thrown.host.close()

  const wide = harness({
    compute(tick, seat) { return seat === 0 ? Array.from({length: 16}, (_, i) => i - 8) : [0] },
  })
  assert.equal(wide.host.run(1), true)
  assert.equal(wide.results[0].values[0].length, 16)
  wide.host.close()

  const tooWide = harness({
    compute() { return Array.from({length: 17}, () => 1) },
  })
  assert.equal(tooWide.host.run(1), false)
  tooWide.host.close()

  const empty = harness({compute() { return [] }})
  assert.equal(empty.host.run(1), false)
  empty.host.close()
})

test('revocation drops early samples and recomputes missing jobs immediately', t => {
  t.mock.timers.enable({apis: ['setTimeout']})
  const {host, results} = harness()
  host.setDirect(true)
  host.run(1)
  assert.equal(host.receive({tick: 2, seat: 1, value: [7]}), true)
  host.setDirect(false)
  assert.equal(host.receive({tick: 1, seat: 1, value: [7]}), false)
  host.run(2)
  assert.deepEqual(results.map(r => r.source), ['fallback', 'local'])
  assert.deepEqual(results[1].values[1], values(2, 1))
  host.close()
  t.mock.timers.tick(200)
  assert.equal(results.length, 2)
  assert.equal(host.setDirect(true), false)
})

test('a failed fallback releases later jobs', t => {
  t.mock.timers.enable({apis:['setTimeout']})
  const {host, results} = harness({compute:(tick,seat)=>tick===1 && seat===1 ? null : [tick]})
  host.setDirect(true)
  host.run(1)
  host.run(2)
  host.receive({tick:2, seat:1, value:[2]})
  t.mock.timers.tick(200)
  assert.deepEqual(results.map(r => r.tick), [2])
  host.close()
})

test('onResult arrays are copies and send false after a buffered peer still splits', () => {
  const peer = values(7, 1)
  const {host, results} = harness()
  host.setDirect(true)
  assert.equal(host.receive({tick: 7, seat: 1, value: peer}), true)
  peer[0] = 99
  const loss = harness({sendOk: false, seat: 0})
  loss.host.setDirect(true)
  assert.equal(loss.host.receive({tick: 8, seat: 1, value: values(8, 1)}), true)
  assert.equal(loss.host.run(8), true)
  assert.equal(loss.results[0].source, 'split')
  loss.host.close()
  assert.equal(host.run(7), true)
  results[0].values[0][0] = 0
  assert.deepEqual(results[0].values[1], values(7, 1))
  host.close()
})

test('paired seats exchange through send and receive without arming after join', t => {
  t.mock.timers.enable({apis: ['setTimeout']})
  const results = [[], []]
  const hosts = []
  for (const seat of [0, 1]) {
    hosts[seat] = createSubhosts({
      seat,
      compute: values,
      timeoutMs: 40,
      send: msg => hosts[1 - seat].receive(msg),
      onResult: r => results[seat].push({tick: r.tick, values: r.values.map(v => v.slice()), source: r.source}),
    })
    hosts[seat].setDirect(true)
  }
  assert.equal(hosts[0].run(1), true)
  assert.equal(hosts[1].run(1), true)
  assert.deepEqual(results[0], [{tick: 1, values: [values(1, 0), values(1, 1)], source: 'split'}])
  assert.deepEqual(results[1], [{tick: 1, values: [values(1, 0), values(1, 1)], source: 'split'}])
  t.mock.timers.tick(40)
  assert.equal(results[0].length, 1)
  assert.equal(results[1].length, 1)
  hosts[0].close()
  hosts[1].close()
})

test('close during send does not keep a deadline', t => {
  t.mock.timers.enable({apis: ['setTimeout']})
  const results = []
  const host = createSubhosts({
    seat: 0,
    compute: values,
    timeoutMs: 40,
    send() { host.close(); return true },
    onResult: r => results.push(r),
  })
  host.setDirect(true)
  assert.equal(host.run(1), false)
  t.mock.timers.tick(40)
  assert.equal(results.length, 0)
  assert.equal(host.run(2), false)
})
