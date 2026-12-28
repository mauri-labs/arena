import test from "node:test";
import assert from "node:assert/strict";
import { PredictionLead } from "./prediction-lead.js";

function feed(lead, delays, startSeq = 1, startTick = 0) {
  let seq = startSeq;
  let tick = startTick;
  for (const delay of delays) {
    lead.sent(seq, tick);
    tick += delay;
    lead.accepted(seq, tick);
    seq += 1;
  }
  return { seq, tick };
}

function assertLead(lead) {
  assert.equal(Number.isInteger(lead.steps), true);
  assert.equal(lead.steps >= 1 && lead.steps <= 16, true);
}

test("starts at 2 with no arguments and stays an integer in 1..16", () => {
  const lead = new PredictionLead();
  assert.equal(lead.steps, 2);
  assertLead(lead);
  feed(lead, [0, 0, 40, 40, 40]);
  assertLead(lead);
  feed(lead, Array(24).fill(40), 6, 120);
  assert.equal(lead.steps, 16);
  feed(lead, Array(40).fill(0), 30, 1080);
  assert.equal(lead.steps, 1);
});

test("steady delay converges and stays there", () => {
  const lead = new PredictionLead();
  feed(lead, Array(32).fill(4));
  assert.equal(lead.steps, 4);
  feed(lead, Array(16).fill(4), 33, 128);
  assert.equal(lead.steps, 4);
});

test("deterministic jitter stays near the typical delay", () => {
  const lead = new PredictionLead();
  const delays = [];
  for (let i = 0; i < 40; i++) delays.push(i % 2 === 0 ? 3 : 5);
  feed(lead, delays);
  assertLead(lead);
  assert.equal(lead.steps >= 3 && lead.steps <= 5, true);
  const mid = lead.steps;
  feed(lead, delays, 41, delays.reduce((sum, n) => sum + n, 0));
  assert.equal(Math.abs(lead.steps - mid) <= 1, true);
});

test("one late ack does not permanently inflate lead", () => {
  const lead = new PredictionLead();
  let cursor = feed(lead, Array(24).fill(3));
  assert.equal(lead.steps, 3);
  cursor = feed(lead, [16], cursor.seq, cursor.tick);
  feed(lead, Array(24).fill(3), cursor.seq, cursor.tick);
  assert.equal(lead.steps, 3);
});

test("late ack still measures from the original send tick", () => {
  const lead = new PredictionLead();
  lead.sent(1, 10);
  lead.sent(2, 11);
  lead.accepted(1, 18);
  assertLead(lead);
  assert.equal(lead.steps >= 2, true);
  lead.accepted(2, 19);
  assertLead(lead);
});

test("unknown, duplicate, and older acks leave the estimate unchanged", () => {
  const lead = new PredictionLead();
  feed(lead, Array(20).fill(4));
  const before = lead.steps;
  lead.accepted(99, 200);
  lead.accepted(20, 80);
  lead.accepted(3, 12);
  lead.sent(1, 0);
  assert.equal(lead.steps, before);
});

test("pending memory stays bounded so a very late first send can miss", () => {
  const lead = new PredictionLead();
  for (let seq = 1; seq <= 80; seq++) lead.sent(seq, seq);
  lead.accepted(1, 40);
  assert.equal(lead.steps, 2);
  lead.accepted(80, 86);
  assertLead(lead);
  assert.equal(lead.steps >= 2, true);
});
