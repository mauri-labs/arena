import { connectMatch } from "/sdk/match-v1.js";
import { FIELD as F, clampPaddle } from "./protocol.js";
const court = document.querySelector("#court");
const ctx = court.getContext("2d");
const element = (id) => document.getElementById(id);
const notice = element("notice");
const exit = element("exit");
const colors = ["#eaca79", "#a3d9d4"];
let context;
let latest;
let previous;
let receivedAt = 0;
let closed = false;
let target = F.height / 2,
  localY = target,
  lastInput = 0;
let width = 0,
  height = 0,
  vertical = false,
  scale = 1,
  ox = 0,
  oy = 0;
const keys = /* @__PURE__ */ new Set();
const announcements = element("announcer");
let status = "";
function message(title, detail) {
  const next = title + "|" + detail;
  if (next === status) return;
  status = next;
  notice.hidden = !title;
  element("message").textContent = title;
  element("detail").textContent = detail;
  element("detail").hidden = !detail;
}
function labels() {
  const role = context?.role ?? 0;
  element("player-dot").classList.toggle("right", role === 1);
  element("seat").textContent =
    (vertical ? ["Нижняя", "Верхняя"] : ["Левая", "Правая"])[role] +
    " ракетка — ваша";
  element("controls").textContent = vertical
    ? "Ведите влево или вправо. Стрелки ← →."
    : "Ведите вверх или вниз. Стрелки ↑ ↓.";
}
function resize() {
  const bounds = court.getBoundingClientRect();
  width = bounds.width;
  height = bounds.height;
  vertical = height > width * 1.08;
  scale = Math.max(
    1e-3,
    Math.min(
      (width - 12) / (vertical ? F.height : F.width),
      (height - 12) / (vertical ? F.width : F.height),
    ),
  );
  ox = (width - (vertical ? F.height : F.width) * scale) / 2;
  oy = (height - (vertical ? F.width : F.height) * scale) / 2;
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  court.width = Math.max(1, Math.round(width * dpr));
  court.height = Math.max(1, Math.round(height * dpr));
  labels();
}
new ResizeObserver(resize).observe(court);
function apply(s) {
  const first = !latest;
  const scored = !!latest && String(latest.score) !== String(s.score);
  previous = scored ? void 0 : latest;
  latest = s;
  receivedAt = performance.now();
  if (first && context) {
    localY = s.paddles[context.role];
    target = localY;
  }
  element("left").textContent = String(s.score[0]);
  element("right").textContent = String(s.score[1]);
  if (scored) announcements.textContent = "Счёт " + s.score.join(" — ");
  if (s.phase === "finished") {
    const title =
      s.reason === "left"
        ? "Игрок вышел"
        : s.reason === "abandoned"
          ? "Связь потеряна"
          : s.score[0] === s.score[1]
            ? "Ничья"
            : s.score[context.role] > s.score[1 - context.role]
              ? "Вы выиграли"
              : "Соперник победил";
    message(
      title,
      "Счёт " + s.score.join(" : ") + ". Можно вернуться в гостиную.",
    );
  } else if (s.phase === "waiting")
    message(
      "Ждём соперника",
      "До 3 очков или 90 секунд. Отбивайте мяч своей ракеткой.",
    );
  else if (!s.online.every(Boolean))
    message(
      "Соперник переподключается",
      "Матч продолжается по серверным часам.",
    );
  else if (s.serveMs > 0)
    message("Подача через " + Math.ceil(s.serveMs / 1e3), "");
  else message("", "");
}
const match = connectMatch({
  encoding: "protobuf",
  onContext(c) {
    context = c;
    exit.disabled = false;
    labels();
  },
  onState: apply,
  onStatus: (title) => message(title, ""),
  onFinished(_, frame) {
    closed = true;
    keys.clear();
    if (frame.status === "aborted")
      message("Партия прервана", "Вернитесь в гостиную и начните новый матч.");
  },
});
if (parent === window && !window.webkit?.messageHandlers?.mauriGames)
  message(
    "Откройте матч в клубе",
    "Для дуэли нужны два игрока с приглашением в один клуб.",
  );
exit.addEventListener("click", () => {
  if (context) match.returnToClub();
});
function input(y) {
  target = clampPaddle(y);
}
function pointer(ev) {
  const bounds = court.getBoundingClientRect();
  const y = vertical
    ? (ev.clientX - bounds.left - ox) / scale
    : (ev.clientY - bounds.top - oy) / scale;
  input(y);
}
court.addEventListener("pointerdown", (ev) => {
  if (!ev.isPrimary) return;
  court.focus({ preventScroll: true });
  court.setPointerCapture(ev.pointerId);
  pointer(ev);
});
court.addEventListener("pointermove", (ev) => {
  if (
    ev.isPrimary &&
    (ev.pointerType === "mouse" || court.hasPointerCapture(ev.pointerId))
  )
    pointer(ev);
});
const inputKeys = [
  "ArrowLeft",
  "ArrowRight",
  "ArrowUp",
  "ArrowDown",
  "KeyA",
  "KeyD",
  "KeyW",
  "KeyS",
];
window.addEventListener("keydown", (ev) => {
  if (inputKeys.includes(ev.code)) {
    ev.preventDefault();
    keys.add(ev.code);
  }
});
window.addEventListener("keyup", (ev) => keys.delete(ev.code));
window.addEventListener("blur", () => keys.clear());
function held(...options) {
  return options.some((x) => keys.has(x)) ? 1 : 0;
}
let lastTarget = Number.NaN;
function updateLocal(dt, now) {
  if (closed || !context || latest?.phase !== "live") return;
  const direction = vertical
    ? held("ArrowRight", "KeyD", "ArrowDown", "KeyS") -
      held("ArrowLeft", "KeyA", "ArrowUp", "KeyW")
    : held("ArrowDown", "KeyS") - held("ArrowUp", "KeyW");
  if (direction) input(target + dt * F.paddleSpeed * direction);
  const diff = target - localY;
  localY += Math.sign(diff) * Math.min(Math.abs(diff), F.paddleSpeed * dt);
  if (
    now - lastInput >= 33 &&
    lastTarget !== target &&
    match.sendInput({ type: "move", y: target })
  ) {
    lastInput = now;
    lastTarget = target;
  }
}
function render(now) {
  if (!width || !height) return;
  const dpr = court.width / width;
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, width, height);
  ctx.save();
  ctx.translate(ox, oy);
  ctx.scale(scale, scale);
  if (vertical) {
    ctx.translate(0, F.width);
    ctx.rotate(-Math.PI / 2);
  }
  ctx.strokeStyle = "#718272";
  ctx.lineWidth = 2;
  ctx.strokeRect(2, 2, F.width - 4, F.height - 4);
  ctx.strokeStyle = "#647766";
  ctx.setLineDash([9, 14]);
  ctx.beginPath();
  ctx.moveTo(F.width / 2, 9);
  ctx.lineTo(F.width / 2, F.height - 9);
  ctx.stroke();
  ctx.setLineDash([]);
  ctx.strokeStyle = "#526555";
  ctx.beginPath();
  ctx.arc(F.width / 2, F.height / 2, 55, 0, Math.PI * 2);
  ctx.stroke();
  const fade = Math.max(0, Math.min(1, (now - receivedAt) / 50));
  const blend = (a, b2) => a + (b2 - a) * fade;
  for (const role of [0, 1]) {
    const next = latest?.paddles[role] ?? F.height / 2;
    const y =
      role === context?.role && latest?.phase === "live"
        ? localY
        : blend(previous?.paddles[role] ?? next, next);
    const x = role === 0 ? F.inset : F.width - F.inset - F.paddleWidth;
    ctx.shadowColor = colors[role];
    ctx.shadowBlur = 7;
    ctx.fillStyle = colors[role];
    ctx.fillRect(x, y - F.paddleHeight / 2, F.paddleWidth, F.paddleHeight);
    ctx.shadowBlur = 0;
  }
  const b = latest?.ball ?? { x: F.width / 2, y: F.height / 2 };
  ctx.fillStyle = "#fff4d5";
  ctx.shadowColor = "#f2df92";
  ctx.shadowBlur = 7;
  ctx.beginPath();
  ctx.arc(
    blend(previous?.ball.x ?? b.x, b.x),
    blend(previous?.ball.y ?? b.y, b.y),
    F.radius,
    0,
    Math.PI * 2,
  );
  ctx.fill();
  ctx.restore();
  const sec = Math.ceil(
    Math.max(
      0,
      (latest?.remainingMs ?? 9e4) -
        (latest?.phase === "live" ? now - receivedAt : 0),
    ) / 1e3,
  );
  const display =
    Math.floor(sec / 60) + ":" + String(sec % 60).padStart(2, "0");
  if (element("clock").textContent !== display)
    element("clock").textContent = display;
}
let raf = 0,
  lastFrame = performance.now();
function frame(now) {
  updateLocal(Math.min(0.05, (now - lastFrame) / 1e3), now);
  lastFrame = now;
  render(now);
  raf = requestAnimationFrame(frame);
}
function visibility() {
  cancelAnimationFrame(raf);
  keys.clear();
  if (!document.hidden) {
    lastFrame = performance.now();
    raf = requestAnimationFrame(frame);
  }
}
document.addEventListener("visibilitychange", visibility);
window.addEventListener(
  "pagehide",
  () => {
    closed = true;
    cancelAnimationFrame(raf);
    match.dispose();
  },
  { once: true },
);
resize();
visibility();
