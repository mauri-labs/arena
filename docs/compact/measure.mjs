import { WireCodec, PROTOBUF } from "../../sdk/browser/match-v1.js";
import {encode,decode} from "../../sdk/browser/msgpack.js";
const response = await fetch(new URL("/lobby", process.argv[2]), {
  method: "POST",
  headers: { "content-type": "application/msgpack" },
  body: encode({ game: "tele-pong", action: "bot" }),
});
if (!response.ok) throw Error("Lobby status " + response.status);
const { context } = decode(new Uint8Array(await response.arrayBuffer()));
const codec = new WireCodec(),
  socket = new WebSocket(context.wsUrl, [PROTOBUF]);
socket.binaryType = "arraybuffer";
let states = 0,
  schema = 0,
  first = 0,
  total = 0,
  json = 0;
const send = (frame) => socket.send(codec.encode(frame));
const timer = setTimeout(() => socket.close(), 20000);
socket.onopen = () =>
  send({ type: "auth", ticket: context.ticket, protocol: 1 });
socket.onmessage = ({ data }) => {
  const frame = codec.decode(data);
  if (frame.type === "schema") schema = data.byteLength;
  if (frame.type !== "state" || states >= 101) return;
  if (++states === 1) {
    first = data.byteLength;
    return;
  }
  total += data.byteLength;
  json += Buffer.byteLength(JSON.stringify(frame));
  if (states === 101) {
    send({ type: "leave" });
    socket.close();
  }
};
socket.onclose = () => {
  clearTimeout(timer);
  if (states < 2) throw Error("Insufficient snapshots");
  console.log({
    release: context.release,
    schema,
    first,
    samples: states - 1,
    meanBinary: total / (states - 1),
    meanJson: json / (states - 1),
  });
};
