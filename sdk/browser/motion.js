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
export function predictionJournal(capacity) {
  if (!Number.isSafeInteger(capacity) || capacity < 1) throw RangeError('Invalid capacity')
  let ack = 0
  const pending = []
  return {
    append(input) {
      if (pending.length >= capacity || ack + pending.length >= Number.MAX_SAFE_INTEGER) return false
      pending.push(input)
      return true
    },
    batch(limit) {
      if (!Number.isSafeInteger(limit) || limit < 1) throw RangeError('Invalid batch size')
      return {first:ack+1, inputs:pending.slice(0,limit)}
    },
    reconcile(confirmed, state, step) {
      if (!Number.isSafeInteger(confirmed) || confirmed < 0 || confirmed > ack+pending.length)
        throw RangeError('Invalid confirmation')
      if (confirmed < ack) return undefined
      const count = confirmed-ack
      let predicted = state
      for (let i=count; i<pending.length; i++) predicted=step(predicted,pending[i])
      pending.splice(0,count)
      ack=confirmed
      return predicted
    },
    get ack(){return ack},
    get pending(){return pending.length}
  }
}
