import { expect, it } from "vitest";
import { exportAtif, exportAtifMain } from "../src/core/export-atif.js";

it("accepts help only by itself", async () => {
  expect(await exportAtifMain(["--help"])).toBe(0);
  expect(await exportAtifMain(["--help", "extra"])).toBe(2);
});

const base = { schema_version: 1, client: "codex", timestamp: "2026-12-24T00:00:00Z",
  agent_name: "private-name", session_id: "private-token", pid: 8, cwd: "private-directory" };
const lines = (...events: object[]) => events.map(e => JSON.stringify({ ...base, ...e })).join("\n");

it("orders system events and excludes raw metadata and credentials", () => {
  const trajectory = exportAtif(lines(
    { event: "registration_complete", timestamp: "2026-12-24T00:00:01Z" },
    { event: "startup_started", reason: "private-string" }));
  expect(trajectory.schema_version).toBe("ATIF-v1.8");
  expect(trajectory.steps).toMatchObject([{ step_id: 1, source: "system", message: "GPTQueue startup_started" },
    { step_id: 2, source: "system", message: "GPTQueue registration_complete" }]);
  expect(JSON.stringify(trajectory)).not.toContain("private");
});

it("keeps safe hook details and rejects mixed sessions or malformed data", () => {
  const event = { event: "hook_binding_outcome", cause: "socket_missing", outcome: "transport_error", terminal: true };
  expect(exportAtif(lines(event)).steps[0]?.message).toContain("transport_error socket_missing final");
  for (const input of ["", "{}",
    lines({ event: "startup_started", code: "bound" }, { event: "startup_started", reason: "caller_abort" }), lines(event, { ...event, session_id: "other" }),
    lines({ event: "startup_started" }, { event: "registration_complete", pid: 7 }),
    lines({ ...event, cause: "secret" }), lines(event, { event: "registration_complete" })]) {
    expect(() => exportAtif(input)).toThrow();
  }
});

it("accepts single-session registration evidence from each client", () => {
  for (const runtime of ["claude", "agy", "pi", "codex", "opencode", "generic", "unknown"]) {
    const entry = { runtime, at: base.timestamp, session_tag: "private-tag", via: "register" };
    const report = { schema_version: 1, coverage: "incomplete", truncated: false, events: [entry] };
    const result = exportAtif(JSON.stringify(report));
    expect(result.agent.name).toBe("gptqueue-" + runtime);
    expect(result.steps[0]?.message).toContain("incomplete");
    expect(JSON.stringify(result)).not.toContain("private");
    expect(() => exportAtif(JSON.stringify({ ...report, truncated: true }))).toThrow();
  }
});
