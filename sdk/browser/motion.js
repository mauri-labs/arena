// Slots refer to the order of players in the preceding street roster.
export function readMotion(data, visit, capacity = 255) {
  if (data.byteLength < 8 || data.getUint16(0) !== 0x4447 || data.getUint8(2) !== 1) return false;
  const count = data.getUint8(3);
  if (count > capacity || data.byteLength !== 8 + count * 8) return false;
  for(let offset=8;offset<data.byteLength;offset+=8) if(data.getUint8(offset)>=capacity)return false;
  const metres = (offset) =>
    (data.getUint16(offset, true) + data.getInt8(offset + 2) * 65536) / 100;
  for (let offset = 8; offset < data.byteLength; offset += 8) {
    visit(data.getUint8(offset), metres(offset + 1), metres(offset + 4), data.getUint8(offset + 7) * Math.PI / 128);
  }
  return true;
}

// One journal per visit. The caller supplies immutable inputs and a pure
// simulation step. Never discard unconfirmed ticks to make space.
// Pending inputs live in a lazily grown reusable ring; acked slots clear.
export function predictionJournal(capacity) {
  if (!Number.isSafeInteger(capacity) || capacity < 1) throw RangeError('Invalid capacity')
  let ack = 0, head = 0, size = 0, slots = []
  function slot(i) {
    return slots[(head + i) % slots.length]
  }
  function grow() {
    const next = new Array(Math.min(capacity, Math.max(1, slots.length * 2)))
    for (let i = 0; i < size; i++) next[i] = slot(i)
    slots = next
    head = 0
  }
  return {
    append(input) {
      if (size >= capacity || ack + size >= Number.MAX_SAFE_INTEGER) return false
      if (size === slots.length) grow()
      slots[(head + size) % slots.length] = input
      size++
      return true
    },
    batch(limit) {
      if (!Number.isSafeInteger(limit) || limit < 1) throw RangeError('Invalid batch size')
      const n = Math.min(limit, size), inputs = []
      for (let i = 0; i < n; i++) inputs.push(slot(i))
      return {first: ack + 1, inputs}
    },
    reconcile(confirmed, state, step) {
      if (!Number.isSafeInteger(confirmed) || confirmed < 0 || confirmed > ack + size)
        throw RangeError('Invalid confirmation')
      if (confirmed < ack) return undefined
      const count = confirmed - ack
      let predicted = state
      for (let i = count; i < size; i++) predicted = step(predicted, slot(i))
      for (let i = 0; i < count; i++) {
        slots[head] = undefined
        head = (head + 1) % slots.length
      }
      size -= count
      if (!size) head = 0
      ack = confirmed
      return predicted
    },
    get ack(){return ack},
    get pending(){return size}
  }
}
