// Run with the local launch URL printed by "dg match dev <example>".
// npm install --no-save playwright-core or set MAURI_PLAYWRIGHT to its local module.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { existsSync } from "node:fs";
const require = createRequire(import.meta.url);
const { chromium } = require(process.env.MAURI_PLAYWRIGHT || "playwright-core");
const [game, launch] = process.argv.slice(2);
assert.ok(
  ["tutorial-map", "tele-pong"].includes(game) && launch,
  "pass the game slug and local launch URL",
);
const origin = new URL(launch);
assert.ok(
  ["localhost", "127.0.0.1"].includes(origin.hostname),
  "test requires a local dev launcher",
);
const chrome = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const browser = await chromium.launch({
  ...(process.env.CHROME_PATH || existsSync(chrome)
    ? { executablePath: process.env.CHROME_PATH || chrome }
    : {}),
  args: ["--autoplay-policy=no-user-gesture-required"],
});
const errors = [];
async function player(seat) {
  const context = await browser.newContext(
    seat === 0
      ? { viewport: { width: 1000, height: 650 } }
      : {
          viewport: { width: 390, height: 740 },
          hasTouch: true,
          isMobile: true,
          deviceScaleFactor: 2,
        },
  );
  const page = await context.newPage();
  page.on("pageerror", (e) => errors.push(e.message));
  const sent = [];
  page.on("websocket", (ws) =>
    ws.on("framesent", (event) => {
      const packet = JSON.parse(event.payload);
      // Record input only; authentication packets never leave this callback.
      if (packet.type === "input") sent.push(packet);
    }),
  );
  const link = new URL(launch);
  link.searchParams.set("seat", String(seat));
  await page.goto(link.href);
  return { page, frame: page.frameLocator("iframe"), sent };
}
async function expectText(locator, value) {
  await locator.filter({ hasText: value }).waitFor({ timeout: 24000 });
}
try {
  const [a, b] = await Promise.all([player(0), player(1)]);
  if (game === "tutorial-map") {
    await expectText(a.frame.locator("#map-name"), "Старый порт");
    await expectText(a.frame.locator("#message"), "Ваш ход");
    await expectText(b.frame.locator("#message"), "Ход соперника");
    assert.equal(
      await a.frame.getByRole("button", { name: "На восток" }).isEnabled(),
      false,
    ); // solid wall
    await a.frame.getByRole("button", { name: "На север" }).click();
    await expectText(b.frame.locator("#message"), "Ваш ход");
    await b.frame.getByRole("button", { name: "На север" }).tap();
    await expectText(a.frame.locator("#message"), "Ваш ход");
    await a.page.reload();
    await expectText(a.frame.locator("#message"), "Ваш ход");
    assert.equal(
      await a.frame.locator(".tile.current").getAttribute("aria-label"),
      "Клетка 1, 1, вы здесь",
    );
    await a.frame.getByRole("button", { name: "На восток" }).click();
    await b.frame.getByRole("button", { name: "На север" }).tap();
    await a.frame.getByRole("button", { name: "На восток" }).click();
    await expectText(a.frame.locator("#message"), "Вы нашли маяк!");
    await expectText(b.frame.locator("#message"), "Соперник нашёл маяк");
    assert.equal(await a.frame.locator(".visited").count(), 4);
    assert.equal(await b.frame.locator(".visited").count(), 3);
  } else {
    await expectText(a.frame.locator("#seat"), "Левая");
    await expectText(b.frame.locator("#seat"), "Верхняя");
    await a.frame.locator("#court").focus();
    await a.page.keyboard.down("ArrowDown");
    await a.page.waitForTimeout(500);
    await a.page.keyboard.up("ArrowDown");
    const court = await b.frame.locator("#court").boundingBox();
    await b.page.touchscreen.tap(
      court.x + court.width * 0.2,
      court.y + court.height * 0.6,
    );
    await expectText(
      a.frame.locator("#message"),
      /Вы выиграли|Соперник победил|Ничья/,
    );
    await expectText(
      b.frame.locator("#message"),
      /Вы выиграли|Соперник победил|Ничья/,
    );
    assert.equal(
      await a.frame.locator(".score").innerText(),
      await b.frame.locator(".score").innerText(),
    );
    assert.ok(
      a.sent.some((p) => p.type === "input" && p.seq >= 1 && p.payload?.type === "move") &&
        b.sent.some((p) => p.type === "input" && p.seq >= 1 && p.payload?.type === "move"),
      "each real client sent sequenced paddle input",
    );
  }
  for (const player of [a, b]) {
    await player.frame.locator("#exit").click();
    await expectText(player.page.locator("body"), "Матч закрыт");
  }
  assert.deepEqual(errors, []);
  console.log(
    "PASS",
    game,
    "desktop + touch, two seats, matched result, both returns",
  );
} finally {
  await browser.close();
}
