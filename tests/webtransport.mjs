// Reusable local browser check for direct WebTransport admission and codec offer.
import assert from "node:assert/strict";

const DEADLINE_MS = 1800;

async function expectReadyRejected(target, url, pin) {
  const outcome = await target.evaluate(
    async ({ url, pin, ms }) => {
      const value = Uint8Array.from(atob(pin), (c) => c.charCodeAt(0));
      const options = {
        serverCertificateHashes: [{ algorithm: "sha-256", value }],
      };
      let wt;
      try {
        wt = new WebTransport(url, options);
      } catch {
        return "construct";
      }
      wt.closed.catch(() => {});
      let timer;
      try {
        return await Promise.race([
          wt.ready.then(
            () => "ready",
            () => "rejected",
          ),
          new Promise((resolve) => {
            timer = setTimeout(() => resolve("timeout"), ms);
          }),
        ]);
      } finally {
        clearTimeout(timer);
        try {
          wt.close();
        } catch {}
      }
    },
    { url, pin, ms: DEADLINE_MS },
  );
  assert.equal(
    outcome,
    "rejected",
    `expected wt.ready rejection for ${url}, got ${outcome}`,
  );
}

/**
 * Local integration check against a live direct listener.
 * `page` is already on the trusted origin; `otherPage` is on a different origin.
 * `endpoint` is the exact HTTPS origin (with port); `pin` is standard Base64 SHA-256 DER.
 */
export async function checkDirect({ page, otherPage, endpoint, pin, shards = 1 }) {
  assert.equal(typeof endpoint, "string");
  assert.equal(typeof pin, "string");
  assert.ok(page && otherPage);

  const id = "a" + crypto.randomUUID().slice(1);
  const base = new URL(endpoint);
  const first = Number(base.port || 443);
  const index = Number(BigInt("0x" + id.replaceAll("-", "").slice(0, 16)) % BigInt(shards));
  base.port = String(first + index);
  endpoint = base.origin;
  const canonical = `${endpoint}/wt/${id}`;
  if (shards > 1) {
    base.port = String(first + (index + 1) % shards);
    await expectReadyRejected(page, `${base.origin}/wt/${id}`, pin);
  }

  const closeCode = await page.evaluate(
    async ({ url, pin, ms }) => {
      const value = Uint8Array.from(atob(pin), (c) => c.charCodeAt(0));
      const options = {
        serverCertificateHashes: [{ algorithm: "sha-256", value }],
      };
      let wt;
      try {
        wt = new WebTransport(url, options);
      } catch {
        throw new Error("WebTransport constructor failed");
      }
      wt.closed.catch(() => {});
      let timer;
      try {
        const deadline = new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error("timeout")), ms);
        });
        await Promise.race([wt.ready, deadline]);
        const stream = await Promise.race([
          wt.createBidirectionalStream(),
          deadline,
        ]);
        const writer = stream.writable.getWriter();
        const reader = stream.readable.getReader();
        await Promise.race([writer.write(Uint8Array.of(1)), deadline]);
        const { value: reply, done } = await Promise.race([
          reader.read(),
          deadline,
        ]);
        if (done || !reply || reply.length !== 1 || reply[0] !== 1) {
          throw new Error("Unexpected match codec");
        }
        // Authentication must be enforced on the direct listener too.
        const data = new TextEncoder().encode(
          JSON.stringify({ type: "auth", ticket: "invalid", protocol: 1 }),
        );
        const frame = new Uint8Array(4 + data.length);
        new DataView(frame.buffer).setUint32(0, data.length);
        frame.set(data, 4);
        await Promise.race([writer.write(frame), deadline]);
        const control = new Uint8Array(4);
        for (let offset = 0; offset < 4;) {
          const part = await Promise.race([reader.read(), deadline]);
          if (part.done) throw new Error("Expected a close code");
          control.set(part.value, offset);
          offset += part.value.length;
        }
        return new DataView(control.buffer).getUint32(0);
      } finally {
        clearTimeout(timer);
        try {
          wt.close();
        } catch {}
      }
    },
    { url: canonical, pin, ms: DEADLINE_MS },
  );
  assert.equal(closeCode, 0x80000000 + 4401);

  await expectReadyRejected(page, `${endpoint}/wt/not-a-uuid`, pin);
  await expectReadyRejected(page, `${endpoint}/wt/${id.toUpperCase()}`, pin);
  await expectReadyRejected(page, `${canonical}?x=1`, pin);
  await expectReadyRejected(
    otherPage,
    canonical,
    pin,
  );
}
