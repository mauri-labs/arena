import { localBot, connectWithDiagnostics } from "./local.js";
import { encode, decode } from "./msgpack.js";
import { fleetUI } from "./fleet.js";
import { game, title } from "./game.js";
const sdk = window.MauriGames,
  mp = sdk?.multiplayer;
document.body.classList.toggle("portal", sdk?.target === "portal");
const connectMatch =
  mp?.connectMatch ?? (await import("/sdk/match-v1.js")).connectMatch;
const query = new URLSearchParams(location.search);
const practice = ({ firstSeat } = {}) =>
  localBot({
    tickHz: game === "quiz" ? 1 : 0,
    firstSeat:
      firstSeat ??
      (["tic-tac-toe", "battleship"].includes(game)
        ? crypto.getRandomValues(new Uint8Array(1))[0] % 2
        : 0),
  });
const embedded =
  !mp && (window.parent !== window || query.get("native") === "1");
const $ = (id) => document.getElementById(id),
  table = $("table");
const [art, hint] = {
  "tic-tac-toe": [
    "×○",
    "Соберите три знака в ряд по горизонтали, вертикали или диагонали. Крестики ходят первыми.",
  ],
  battleship: [
    "⚓≈",
    "Расставьте шесть кораблей и потопите флот соперника. После попадания вы ходите ещё раз.",
  ],
  cards: [
    "7♦",
    "Выберите карту втайне от соперника. Старшая приносит очко, обе уходят со стола. Выиграйте три из пяти раундов.",
  ],
  quiz: [
    "?✦",
    "Пять вопросов, по 15 секунд на ответ. За каждый верный ответ вы получите одно очко.",
  ],
}[game];
document.documentElement.dataset.game = game;
document.title = document.querySelector("h1").textContent = title;
$("brand").textContent = game === "quiz" ? "2–8 игроков" : "Два игрока";
$("hint").textContent = hint;
for (const c of art) element("b", c, $("art"));
const status = (text) => ($("status").textContent = text);
let firstSeat, drawFleet;
let connection,
  member,
  code,
  timer,
  latest,
  ended = false,
  seats = 2,
  generation = 0,
  watching = false;
function element(tag, text, parent = table, cls = "") {
  const n = document.createElement(tag);
  n.textContent = text;
  n.className = cls;
  parent.append(n);
  return n;
}
function button(label, click, disabled = false, parent = table, cls = "") {
  const b = element("button", label, parent, cls);
  b.disabled = disabled;
  b.onclick = click;
  return b;
}
async function lobby(action) {
  const current = generation;
  const payload = {
    game,
    action,
    seats: action === "bot" ? 2 : seats,
  };
  if (["quick", "create", "bot"].includes(action) && firstSeat !== undefined)
    payload.firstSeat = firstSeat;
  if (member !== undefined) payload.member = member;
  if (code !== undefined) payload.code = code;
  const r = await fetch("/lobby", {
    method: "POST",
    headers: { "Content-Type": "application/msgpack" },
    body: encode(payload),
  });
  if (!r.ok) throw Error("Комната недоступна");
  const data = decode(new Uint8Array(await r.arrayBuffer()));
  if (current !== generation) return {};
  member = data.member ?? member;
  code = data.code ?? code;
  return data;
}
async function join(action) {
  const current = generation;
  clearTimeout(timer);
  if (action !== "poll") {
    table.replaceChildren();
    status("Подключаемся…");
  }
  try {
    if (action === "bot" && query.get("arena") !== "server") {
      const context = await practice({ firstSeat });
      if (current === generation) start(context);
      return;
    }
    const data = await lobby(action);
    if (current !== generation) return;
    if (data.context) return start(data.context);
    if (data.status !== "waiting") throw Error();
    status("Ждём соперника · " + code);
    if (action !== "poll") {
      button("Скопировать код", async (e) => {
        try {
          await navigator.clipboard.writeText(code);
          e.target.textContent = "Код скопирован";
        } catch {
          status("Скопируйте код · " + code);
        }
      });
      button("Отмена", leave);
    }
    timer = setTimeout(() => join("poll"), 1200);
  } catch {
    if (current === generation) {
      menu();
      status("Не удалось подключиться. Проверьте код или попробуйте ещё раз.");
    }
  }
}
function reset() {
  generation++;
  clearTimeout(timer);
  member = code = latest = undefined;
  watching = ended = false;
  table.replaceChildren();
  delete table.dataset.round;
  document.body.classList.remove("playing");
  $("exit").hidden = true;
}
async function portal(rematch = false, invite) {
  connection?.dispose();
  reset();
  status("Выберите соперника");
  try {
    start(
      await mp.openLobby({ title, code: invite, rematch, localBot: practice }),
    );
  } catch {
    status("Партия не началась");
    button("Открыть лобби", () => portal());
  }
}
function menu() {
  if (mp) return portal();
  reset();
  status("С кем сыграем?");
  if (["tic-tac-toe", "battleship"].includes(game)) {
    const label = element(
      "label",
      game === "tic-tac-toe" ? "Мой знак " : "Мой ход ",
    );
    const select = element("select", "", label);
    const choices =
      game === "tic-tac-toe"
        ? ["Крестики ×", "Нолики ○"]
        : ["Первый", "Второй"];
    ["Любой", ...choices].forEach(
      (text, i) =>
        (element("option", text, select).value = i ? String(i - 1) : ""),
    );
    select.value = firstSeat ?? "";
    select.onchange = () =>
      (firstSeat = select.value === "" ? undefined : Number(select.value));
  }
  button("Играть с компьютером", () => join("bot"), false, table, "primary");
  if (game === "quiz") {
    const label = element("label", "Игроков в комнате ");
    const select = element("select", "", label);
    for (let n = 2; n <= 8; n++) element("option", n, select);
    select.value = seats;
    select.onchange = () => (seats = Number(select.value));
  }
  button("Быстрый матч", () => join("quick"));
  button("Создать комнату", () => join("create"));
  element("p", "Есть код комнаты?");
  const input = element("input", "");
  input.placeholder = "Код комнаты";
  input.ariaLabel = input.placeholder;
  input.autocapitalize = "characters";
  function enter(action) {
    code = input.value.trim().toUpperCase();
    if (code) join(action);
    else input.focus();
  }
  input.onkeydown = (e) => {
    if (e.key === "Enter") enter("join");
  };
  const row = element("div", "", table, "scores");
  button("Войти", () => enter("join"), false, row);
  button("Смотреть", () => enter("watch"), false, row);
}
function name(i) {
  return i === latest?.botSeat
    ? "Компьютер"
    : i === latest?.seat
      ? "Вы"
      : "Игрок " + (i + 1);
}
function score(points) {
  const row = element("div", "", table, "scores");
  points.forEach((s, i) => element("span", name(i) + " · " + s, row));
}
function render(v) {
  if (ended) return;
  latest = v;
  watching = !!v.spectator;
  const active = v.phase === "live",
    mine = !watching && v.turn === v.seat;
  const choose = (choice) => connection.sendInput({ round: v.round, choice });
  const who = watching
    ? "Наблюдение"
    : game === "tic-tac-toe"
      ? "Ваш знак " + (v.seat === v.firstSeat ? "×" : "○")
      : v.botSeat != null
        ? "С компьютером"
        : "Игрок " + (v.seat + 1);
  status(
    who +
      " · " +
      (!active
        ? "Ждём игроков"
        : v.turn != null
          ? mine
            ? "Ваш ход"
            : watching
              ? "Ходит игрок " + (v.turn + 1)
              : "Ход соперника"
          : "Раунд " + (v.round + 1) + " из 5"),
  );
  table.classList.toggle("placing", !!v.placing);
  const focus = document.activeElement?.ariaLabel;
  table.replaceChildren();
  table.dataset.round = v.round;
  if (v.score) score(v.score);
  if (game === "tic-tac-toe") {
    const grid = element("section", "");
    grid.style.setProperty("--columns", 3);
    v.board.forEach((mark, i) => {
      const cell = button(
        ["", "×", "○"][mark],
        () => choose(i),
        !active || !mine || mark !== 0,
        grid,
      );
      cell.dataset.mark = mark;
      cell.ariaLabel =
        "Клетка " + (i + 1) + " · " + ["свободна", "крестик", "нолик"][mark];
    });
  }
  if (game === "battleship") drawFleet(v);
  if (game === "cards") {
    if (v.last[0] != null)
      element(
        "p",
        "Прошлый раунд · " +
          v.last.map((c, i) => name(i) + " " + c).join(" / "),
      );
    if (!watching) {
      const backs = element("div", "", table, "backs");
      backs.ariaHidden = "true";
      for (let i = 0; i < v.hand.length; i++) element("i", "♦", backs);
      element(
        "p",
        v.picked != null
          ? "Ваша карта — " + v.picked + ". Ждём соперника."
          : v.otherReady
            ? "Соперник готов. Выберите карту."
            : "Выберите карту",
      );
      const hand = element("div", "", table, "hand");
      for (const c of v.hand)
        button(
          c,
          () => choose(c),
          !active || v.picked != null,
          hand,
          c === v.picked ? "chosen" : "",
        ).ariaLabel = "Карта " + c;
    }
  }
  if (game === "quiz") {
    if (v.answer) element("small", "Предыдущий ответ · " + v.answer);
    if (active) {
      element("h2", v.prompt);
      const clock = element("progress", "");
      clock.max = 15;
      clock.value = v.seconds;
      clock.ariaLabel = "Осталось секунд";
      element(
        "p",
        (v.picked != null ? "Ответ принят · " : "") + v.seconds + " с",
      );
      const row = element("div", "", table, "answers");
      v.choices.forEach(
        (c, i) =>
          (button(
            (v.picked === i ? "✓ " : "") + c,
            () => choose(i),
            watching || v.picked != null,
            row,
            v.picked === i ? "chosen" : "",
          ).ariaLabel = c),
      );
    }
  }
  if (v.result) finish(v.result);
  if (focus)
    Array.from(table.querySelectorAll("button"))
      .find((b) => b.ariaLabel === focus)
      ?.focus({ preventScroll: true });
}
function finish(result) {
  if (ended) return;
  ended = true;
  const winners =
    result?.winners ?? (result?.winner != null ? [result.winner] : []);
  const complete = result && ("winner" in result || "winners" in result);
  status(
    !complete
      ? "Партия прервана"
      : !winners.length
        ? "Ничья"
        : !watching && winners.includes(latest?.seat)
          ? winners.length > 1
            ? "Вы разделили первое место"
            : "Вы победили!"
          : "Победа · " + winners.map(name).join(", "),
  );
  if (!watching && mp) {
    if (complete)
      sdk.finish(
        {
          points:
            result.score?.[latest?.seat] ??
            Number(winners.includes(latest?.seat)),
        },
        "finished",
      );
    else sdk.abandon("interrupted");
  }
  if (result?.board)
    table.querySelectorAll("section button").forEach((b, i) => {
      b.dataset.mark = result.board[i];
      b.textContent = ["", "×", "○"][result.board[i]];
    });
  if (result?.score) {
    table.replaceChildren();
    score(result.score);
  }
  if (result?.last)
    element("p", "Последние карты · " + result.last.join(" / "));
  if (result?.answer) element("p", "Последний ответ · " + result.answer);
  for (const b of table.querySelectorAll("button")) b.disabled = true;
  if (!embedded) {
    if (!watching)
      button(
        "Ещё раз",
        () => {
          connection.dispose();
          if (mp) portal(true);
          else if (latest?.botSeat != null) {
            reset();
            join("bot");
          } else join("rematch");
        },
        false,
        table,
        "primary",
      );
    button("Новая игра", leave);
  }
}
function start(context) {
  drawFleet = fleetUI({
    table,
    button,
    element,
    status,
    redraw: render,
    send: (payload) =>
      connection.sendInput({ round: latest.round, ...payload }),
  });
  watching = !!context?.spectator;
  ended = false;
  latest = undefined;
  table.replaceChildren();
  status("Подключаемся…");
  document.body.classList.add("playing");
  $("exit").hidden = false;
  let started = false;
  connection = connectWithDiagnostics(connectMatch, {
    encoding: "protobuf",
    context,
    onContext(c) {
      watching = !!c.spectator;
      if (mp && !watching && !started) {
        started = true;
        sdk.startRun(c.local ? "training" : "normal");
      }
    },
    onState: render,
    onFinished: finish,
    onStatus: status,
    refreshContext: mp
      ? () => mp.refreshContext()
      : context
        ? async () => (await lobby(watching ? "watch" : "poll")).context
        : undefined,
  });
}
function leave() {
  if (embedded) {
    connection?.returnToClub();
    return;
  }
  if (watching || ended) connection?.dispose();
  else {
    connection?.leave();
    if (mp) sdk.abandon("exit");
  }
  connection = undefined;
  if (member && !watching) lobby("cancel").catch(() => {});
  mp?.forgetRoom();
  menu();
}
$("exit").textContent = embedded ? "В клуб" : "В меню";
$("exit").onclick = leave;
sdk?.ready();
const invite = query.get("room") || undefined;
if (mp) portal(false, invite);
else if (embedded) start();
else if (invite) {
  code = invite;
  join("join");
} else menu();
