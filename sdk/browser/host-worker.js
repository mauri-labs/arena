import { hostSession } from "./host-session.js";

let session;
self.onmessage = ({ data: { id, op, args } }) => {
  try {
    let value;
    switch (op) {
      case "open":
        if (session) throw Error("Assignment already active");
        session = hostSession(...args);
        value = { tick: session.tick, clockUs: session.clockUs,
          schedule: session.schedule, packets: session.open() };
        break;
      case "step": value = session.step(...args); break;
      case "baseline": value = session.baseline(...args); break;
      case "snapshot": value = session.snapshot(); break;
      default: throw Error("Unknown host request");
    }
    self.postMessage({ id, value });
  } catch (error) {
    // Validation failures precede guest mutation. A trap fences the worker.
    self.postMessage({ id, error: "Invalid host operation",
      rejected: op === "step" && session?.stopped === false });
  }
};
