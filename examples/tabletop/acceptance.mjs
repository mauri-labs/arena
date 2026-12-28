import {
  WireCodec,
  PROTOBUF,
  JSON_PROTOCOL,
} from "../../sdk/browser/match-v1.js";
import { encode, decode } from "../../sdk/browser/msgpack.js";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
const { chromium } = createRequire(process.cwd() + "/package.json")(
  "playwright-core",
);
const [origin, engine, ...releases] = process.argv.slice(2);
const games = ["tic-tac-toe", "battleship", "cards", "quiz"];
assert(
  ["localhost", "127.0.0.1"].includes(new URL(origin).hostname) ||
    origin === "https://games-test.mauri.one",
);
assert([0, 4].includes(releases.length));
const browser = await chromium.launch({ channel: "chrome" });
const errors = [];
const binary = PROTOBUF;
let child, socket;
async function page(index) {
  const p = await browser.newPage({ viewport: { width: 390, height: 844 } });
  p.setDefaultTimeout(30000);
  p.on("pageerror", (e) => errors.push(e.message));
  const cdp = await p.context().newCDPSession(p);
  await cdp.send("Network.enable");
  let negotiated = false;
  cdp.on("Network.webSocketHandshakeResponseReceived", ({ response }) => {
    negotiated = Object.entries(response.headers).some(
      ([k, v]) => k.toLowerCase() === "sec-websocket-protocol" && v === binary,
    );
  });
  p.on("websocket", (ws) =>
    ws.on("framereceived", ({ payload }) => {
      if (!negotiated || !Buffer.isBuffer(payload))
        errors.push("browser did not negotiate binary Arena frames");
    }),
  );
  await p.goto(
    origin +
      (releases.length
        ? "/releases/" + releases[index] + "/index.html"
        : "/examples/" + games[index] + "/"),
  );
  return p;
}
async function watch(index, code) {
  if (!process.env.ARENA_WATCH) return;
  const viewer = await page(index);
  const codec = new WireCodec();
  viewer.on("websocket", (ws) =>
    ws.on("framereceived", ({ payload }) => {
      const frame = codec.decode(payload);
      if (frame.type !== "state") return;
      if (
        !frame.view.spectator ||
        ["seat", "fleet", "hand", "picked", "otherReady", "answers"].some(
          (key) => key in frame.view,
        )
      )
        errors.push("unexpected spectator projection");
    }),
  );
  await viewer.locator("input").fill(code);
  await viewer.getByText("Смотреть", { exact: true }).click();
  await viewer.locator("#status").filter({ hasText: "Наблюдение" }).waitFor();
  assert.equal(await viewer.locator("#table button:enabled").count(), 0);
  return viewer;
}
async function lobby(data) {
  const r = await fetch(origin + "/lobby", {
    method: "POST",
    headers: { "Content-Type": "application/msgpack" },
    body: encode({ game: "tic-tac-toe", ...data }),
  });
  assert.equal(r.status, 200);
  return decode(new Uint8Array(await r.arrayBuffer()));
}
try {
  // Queue isolation is only safe on the disposable local fixture.
  if (
    releases.length &&
    ["localhost", "127.0.0.1"].includes(new URL(origin).hostname)
  ) {
    const first = await lobby({ action: "quick", firstSeat: 1 });
    const same = await lobby({ action: "quick", firstSeat: 1 });
    assert.notEqual(first.code, same.code);
    const other = await lobby({ action: "quick", firstSeat: 0 });
    assert.equal(other.code, first.code);
    assert.equal(other.status, "matched");
    await lobby({ action: "cancel", code: same.code, member: same.member });
  }
  const jsonGames = (process.env.MAURI_LOBBY_JSON_GAMES || "")
    .split(",")
    .map((g) => g.trim())
    .filter(Boolean);
  const mixed = jsonGames.includes("tic-tac-toe");
  if (!mixed)
    console.log(
      "optional mixed transport skipped: MAURI_LOBBY_JSON_GAMES does not list tic-tac-toe",
    );
  for (const jsonEngine of mixed ? [false, true] : [false]) {
    const p = await page(0);
    const room = await lobby({ action: "create" });
    await p.locator("input").fill(room.code);
    await p.getByText("Войти", { exact: true }).click();
    let launch;
    for (let i = 0; i < 20 && !launch; i++) {
      launch = (
        await lobby({ action: "poll", member: room.member, code: room.code })
      ).context;
      if (!launch) await new Promise((r) => setTimeout(r, 100));
    }
    assert(launch);
    const codec = new WireCodec();
    socket = new WebSocket(
      launch.wsUrl,
      jsonEngine ? [JSON_PROTOCOL] : [binary],
    );
    socket.binaryType = "arraybuffer";
    child = spawn(engine, [], { stdio: ["pipe", "pipe", "inherit"] });
    const done = new Promise((resolve) => child.once("exit", resolve));
    socket.onopen = () => {
      assert.equal(socket.protocol, jsonEngine ? JSON_PROTOCOL : binary);
      child.stdin.write(JSON.stringify(launch) + "\n");
    };
    socket.onmessage = (e) => {
      const message = jsonEngine ? JSON.parse(e.data) : codec.decode(e.data);
      if (message.type !== "schema")
        child.stdin.write(JSON.stringify(message) + "\n");
    };
    socket.onclose = () => child.stdin.end();
    createInterface({ input: child.stdout }).on("line", (frame) =>
      socket.send(jsonEngine ? frame : codec.encode(JSON.parse(frame))),
    );
    const observer = jsonEngine ? undefined : await watch(0, room.code);
    // Wait for the authoritative opening mark before each response. A second
    // click in the same rendered round is stale on a higher-latency connection.
    for (const i of [0, 1]) {
      await p
        .locator("section button")
        .nth(i)
        .filter({ hasText: "×" })
        .waitFor();
      await p
        .locator("section button")
        .nth(i + 3)
        .click();
    }
    await p.getByText("Победа · Игрок 1").waitFor();
    assert.equal(await done, 0);
    socket.close();
    await observer?.close();
    await p.close();
    console.log(
      "Engine and browser completed tic-tac-toe",
      jsonEngine ? "mixed JSON / protobuf" : "protobuf",
    );
  }
  for (const i of [1, 2, 3]) {
    const pages = await Promise.all([page(i), page(i)]);
    if (i === 1) await pages[0].locator("select").selectOption("1");
    await pages[0].getByText("Создать комнату").click();
    const label = pages[0]
      .locator("#status")
      .filter({ hasText: /Ждём соперника · [A-Z0-9]+/ });
    await label.waitFor();
    const code = (await label.textContent()).split(" · ").at(-1);
    await pages[1].locator("input").fill(code);
    await pages[1].getByText("Войти", { exact: true }).click();
    let viewer;
    if (i === 1) {
      const [a] = pages;
      await a.getByText("Вручную", { exact: true }).click();
      viewer = await watch(i, code);
      await a.getByText("Повернуть").click();
      for (const cell of [0, 2, 4, 6])
        await a.locator("section button").nth(cell).click();
      await a.getByText("Повернуть").click();
      for (const cell of [40, 45])
        await a.locator("section button").nth(cell).click();
      await Promise.all(pages.map((q) => q.getByText("Флот готов").click()));
    }
    await Promise.all(
      pages.map((q) =>
        q
          .locator("#status")
          .filter({ hasText: /Ваш ход|Ход соперника|Раунд 1/ })
          .waitFor(),
      ),
    );
    viewer ??= await watch(i, code);
    if (i === 1) {
      // The room creator requested the second turn. The guest hits every
      // manually placed ship and must retain the turn until the final hit.
      const board = pages[1].locator("section").first();
      for (const cell of [
        0, 8, 16, 24, 2, 10, 18, 4, 12, 20, 6, 14, 40, 41, 45,
      ]) {
        await board.locator("button").nth(cell).click();
        if (cell !== 45)
          await pages[1].waitForFunction(
            (i) => document.querySelectorAll("section button")[i]?.disabled,
            cell,
          );
      }
    } else {
      for (let step = 0; step < 5; step++)
        await Promise.all(
          pages.map(async (q) => {
            await q
              .locator('#table[data-round="' + step + '"] button:enabled')
              .first()
              .click();
          }),
        );
    }
    for (const q of pages) {
      await q.getByText("Новая игра").waitFor();
      await q.close();
    }
    await viewer?.close();
    console.log(
      ["", "battleship", "cards", "quiz"][i] + " completed in Chrome",
    );
  }
  if (process.env.ARENA_BOTS)
    for (const i of games.keys()) {
      const q = await page(i);
      await q.setViewportSize({ width: 320, height: 640 });
      if (i < 2) await q.locator("select").selectOption("1");
      await q.getByText("Играть с компьютером").click();
      if (i === 0)
        await q.locator("#status").filter({ hasText: "Ваш знак ○" }).waitFor();
      if (i === 1) {
        await q.getByText("Флот готов").waitFor();
        if (process.env.ARENA_SHOTS)
          await q.screenshot({
            path: process.env.ARENA_SHOTS + "/placement.png",
            fullPage: true,
          });
        await q.getByText("Флот готов").click();
        await q.locator("#table:not(.placing) section").first().waitFor();
      }
      let previous = null;
      for (let step = 0; step < 65; step++) {
        await q.waitForFunction(
          (prev) =>
            document.body.innerText.includes("Новая игра") ||
            (document.querySelector("#table").dataset.round !== prev &&
              document.querySelector("#table button:enabled")),
          previous,
        );
        if (await q.getByText("Новая игра").count()) break;
        assert(
          await q.evaluate(
            () => document.documentElement.scrollWidth <= innerWidth,
          ),
        );
        if (!step && process.env.ARENA_SHOTS)
          await q.screenshot({
            path: process.env.ARENA_SHOTS + "/" + games[i] + ".png",
            fullPage: true,
          });
        previous = await q.locator("#table").getAttribute("data-round");
        await q.locator("#table button:enabled").first().click();
      }
      await q.getByText("Новая игра").click();
      await q.getByText("Играть с компьютером").waitFor();
      await q.close();
      console.log(games[i] + " completed against bot");
    }
  assert.deepEqual(errors, []);
} finally {
  socket?.close();
  child?.kill();
  await browser.close();
}
