import { describe, expect, it } from "vitest";
import { initialBinding, transitionBinding } from "../src/mcp-server/session-binding-state.js";

const a = { name: "a", sessionId: "session-a" };
const b = { name: "b", sessionId: "session-b" };
const target = { ...a, name: "target" };
const initial = initialBinding(null);
const owned = transitionBinding(initial, { type: "register", registration: a });

describe("session binding state", () => {
  it("starts with a name only and consumes a matching owned registration on end", () => {
    const named = initialBinding(a.name);
    expect(named).toMatchObject({ name: a.name, sessionId: null, ownership: null, owned: null });
    expect(owned).toMatchObject({ ...a, ownership: "owned", owned: a });
    expect(transitionBinding(owned, { type: "end", ...a }))
      .toMatchObject({ name: null, sessionId: null, ownership: null, owned: null });
  });

  it("keeps a separately owned registration when ending a borrow", () => {
    const borrowed = transitionBinding(owned, { type: "borrow", registration: b });
    expect(borrowed).toMatchObject({ ...b, ownership: "borrowed", owned: a });
    const cleared = transitionBinding(borrowed, { type: "end", ...b });
    expect(cleared).toMatchObject({ name: null, sessionId: null, ownership: "owned", owned: a });
    expect(transitionBinding(cleared, { type: "release" }))
      .toMatchObject({ name: null, sessionId: null, ownership: null, owned: null });
    expect(transitionBinding(borrowed, { type: "release" }))
      .toMatchObject({ ...b, ownership: null, owned: null });
    expect(owned).toMatchObject({ ...a, ownership: "owned", owned: a });
  });

  it("retains an adopted session when its reconnect candidate was superseded", () => {
    const adopted = transitionBinding(owned, { type: "adopt", generation: null, registration: b });
    expect(adopted).toEqual({ ...owned, retained: [b] });
  });

  it("adopts the held session and tracks a late adoption separately after switching sessions", () => {
    const adopted = transitionBinding(owned, { type: "adopt", generation: owned.generation, registration: target });
    expect(adopted).toMatchObject({ ...target, ownership: "owned", owned: target, retained: [] });

    const borrowed = transitionBinding(owned, { type: "borrow", registration: b });
    const late = transitionBinding(borrowed, { type: "adopt", generation: owned.generation, registration: target });
    expect(late).toEqual({ ...borrowed, owned: null, retained: [target] });
  });

  it("keeps older same-name registrations and deduplicates retained sessions", () => {
    const replacement = { ...a, sessionId: "replacement" };
    const rotated = transitionBinding(owned, {
      type: "register", registration: replacement,
    });
    expect(rotated).toMatchObject({ ...replacement, owned: replacement, retained: [a] });
    expect(transitionBinding(rotated, { type: "retain", registration: a })).toEqual(rotated);
    expect(transitionBinding(rotated, { type: "drainRetained" })).toEqual({ ...rotated, retained: [] });
    expect(owned.retained).toEqual([]);
  });

  it("ends the exact registration after A → B → A", () => {
    const heldB = transitionBinding(owned, { type: "borrow", registration: b });
    const secondA = transitionBinding(heldB, { type: "borrow", registration: a });
    expect(transitionBinding(secondA, { type: "end", ...a }))
      .toMatchObject({ name: null, sessionId: null, ownership: null, owned: null, generation: secondA.generation + 1 });
  });

  it("consumes a closed owned record while preserving the newer borrowed binding", () => {
    const replacement = { ...a, sessionId: "replacement" };
    const borrowed = transitionBinding(owned, { type: "borrow", registration: replacement });
    expect(transitionBinding(borrowed, { type: "end", ...a })).toEqual({ ...borrowed, owned: null });
  });

  it("consumes a closed retained record while preserving the newer owned binding", () => {
    const replacement = { ...a, sessionId: "replacement" };
    const rotated = transitionBinding(owned, { type: "register", registration: replacement });
    expect(transitionBinding(rotated, { type: "end", ...a })).toEqual({ ...rotated, retained: [] });
  });
});
