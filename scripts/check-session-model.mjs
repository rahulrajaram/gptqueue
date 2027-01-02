#!/usr/bin/env node
import { spawnSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const formal = fileURLToPath(new URL("../formal/", import.meta.url));
const invariantCounts = {
  SessionLifecycle: 6,
  BindingLifecycle: 9,
  RuntimePublication: 3,
  RegistrationOrder: 4,
  ConcurrentResumes: 3,
  ForkDelivery: 5,
  ArchiveRouting: 4,
  BridgeDelivery: 6,
};

// Each pair gives the required numbers of clean invariants and counterexamples.
const historicalCoverage = {
  SessionLifecycle: { "41b1fcf": [0, 3], dd3aec5: [3, 3] },
  BindingLifecycle: { "41b1fcf": [0, 3], dd3aec5: [4, 2], bdaec76: [0, 1] },
  RuntimePublication: { dd3aec5: [0, 2] },
  RegistrationOrder: { c606011: [2, 2] },
  ConcurrentResumes: { c606011: [1, 2] },
  ForkDelivery: { sessionOnly: [2, 3] },
  ArchiveRouting: { presence: [3, 1] },
  BridgeDelivery: { ephemeral: [0, 6] },
};

function requireKeys(record, keys, label) {
  if (!record || typeof record !== "object" || Array.isArray(record) ||
      Object.keys(record).length !== keys.length || !keys.every((key) => Object.hasOwn(record, key))) {
    throw new Error(`${label} must contain exactly: ${keys.join(", ")}`);
  }
}

function readInvariants(module) {
  const source = readFileSync(join(formal, `${module}.tla`), "utf8");
  const next = /^Next\s*==/m.exec(source);
  // The specs place all safety invariants after Next.
  const invariants = next ? [...source.slice(next.index + next[0].length)
    .matchAll(/^([A-Za-z][A-Za-z0-9_]*)\s*==/gm)]
    .map(([, name]) => name)
    .filter((name) => name !== "Spec" && !name.startsWith("Diagnostic")) : [];
  if (invariants.length !== invariantCounts[module]) {
    throw new Error(`${module} expected ${invariantCounts[module]} safety invariants after Next, found ${invariants.length}`);
  }
  return invariants;
}

function readChecks() {
  const manifest = JSON.parse(readFileSync(join(formal, "checks.json"), "utf8"));
  const modules = Object.keys(historicalCoverage);
  requireKeys(manifest, modules, "formal/checks.json");
  const models = readdirSync(formal).filter((name) => name.endsWith(".tla"));
  if (models.length !== modules.length || !modules.every((module) => models.includes(`${module}.tla`))) {
    throw new Error("formal/*.tla must match the modules in historicalCoverage");
  }

  return modules.flatMap((module) => {
    const invariants = readInvariants(module);
    const coverage = historicalCoverage[module];
    requireKeys(manifest[module], Object.keys(coverage), module);
    const historical = Object.entries(coverage).flatMap(([revision, [cleanCount, violationCount]]) => {
      const label = `${module} ${revision}`;
      const controls = manifest[module][revision];
      requireKeys(controls, cleanCount ? ["clean", "violations"] : ["violations"], label);
      const { clean = [], violations } = controls;
      const expected = Object.entries(violations ?? {});
      const violatingNames = expected.map(([name]) => name);
      if (!Array.isArray(clean) || clean.length !== cleanCount ||
          expected.length !== violationCount ||
          new Set([...clean, ...violatingNames]).size !== cleanCount + violationCount ||
          !clean.every((name) => invariants.includes(name)) ||
          !expected.every(([name, actions]) => invariants.includes(name) &&
            Array.isArray(actions) && actions.length > 0 && new Set(actions).size === actions.length &&
            actions.every((action) => typeof action === "string" && /^[A-Za-z][A-Za-z0-9_]*$/.test(action)))) {
        throw new Error(`${label} requires ${cleanCount} clean and ${violationCount} violating invariants with trace actions`);
      }
      return [
        ...(cleanCount ? [{ module, revision, invariants: clean }] : []),
        ...expected.map(([violation, requiredActions]) => ({
          module, revision, invariants: [violation], violation, requiredActions,
        })),
      ];
    });
    const finalRevision = module === "BridgeDelivery"
      ? "supervised"
      : ["ForkDelivery", "ArchiveRouting"].includes(module)
        ? "checked"
        : module === "BindingLifecycle"
          ? "fenced"
          : "bdaec76";
    const checks = [...historical, { module, revision: finalRevision, invariants }];
    if (module === "BindingLifecycle") {
      const violation = "DiagnosticNoAdoptionSurvivingStaleClose";
      checks.push({
        module, revision: finalRevision, invariants: [violation], violation, coverage: true,
        requiredActions: ["BeginClose", "BeginAdoption", "MoveRecord", "CloseRecord", "FinishClose", "FinishAdoption"],
      });
    }
    if (["RuntimePublication", "RegistrationOrder", "ConcurrentResumes"].includes(module)) {
      const violation = "DiagnosticNeverSettled";
      checks.push({ module, revision: finalRevision, invariants: [violation], violation, coverage: true });
    }
    if (module === "ConcurrentResumes") {
      for (const violation of ["DiagnosticNoSupersession", "DiagnosticNoSharedSuccess"]) {
        checks.push({ module, revision: finalRevision, invariants: [violation], violation, coverage: true });
      }
    }
    if (module === "ArchiveRouting") {
      for (const violation of ["DiagnosticNoRebind", "DiagnosticNoStaleRefusal"]) {
        checks.push({ module, revision: finalRevision, invariants: [violation], violation, coverage: true });
      }
    }
    if (module === "ForkDelivery") {
      for (const violation of ["DiagnosticNoRoundTrip", "DiagnosticNoCopiedPair",
        "DiagnosticNoStrandedReply", "DiagnosticTaskAckImpliesReply"]) {
        checks.push({ module, revision: finalRevision, invariants: [violation], violation, coverage: true });
      }
    }
    if (module === "BridgeDelivery") {
      for (const violation of [
        "DiagnosticNoWakeCrashRecovery",
        "DiagnosticNoQuietBeforeTaskDrain",
        "DiagnosticNoReconnectRecovery",
        "DiagnosticNoLeaseExpireRecovery",
        "DiagnosticNoArchiveHold",
      ]) {
        checks.push({ module, revision: finalRevision, invariants: [violation], violation, coverage: true });
      }
    }
    return checks;
  });
}

function runCheck({ module, revision, invariants, violation, requiredActions = [], coverage }, java, jar, fullTrace) {
  const label = `${module} ${revision} [${invariants.join(", ")}]`;
  const cwd = mkdtempSync(join(tmpdir(), "gptqueue-tlc-"));
  try {
    copyFileSync(join(formal, `${module}.tla`), join(cwd, `${module}.tla`));
    writeFileSync(join(cwd, "run.cfg"), [
      "INIT Init", "NEXT Next", `CONSTANT Revision = "${revision}"`,
      ...invariants.map((name) => `INVARIANT ${name}`), "",
    ].join("\n"));

    const { status, signal, error, stdout, stderr } = spawnSync(java, [
      "-Xmx1g", "-XX:+UseParallelGC", "-cp", jar, "tlc2.TLC",
      "-deadlock", "-noGenerateSpecTE", "-workers", "1", "-config", "run.cfg", module,
    ], { cwd, encoding: "utf8", timeout: 120_000, killSignal: "SIGKILL", maxBuffer: 8 * 1024 * 1024 });
    const output = (stdout ?? "").replace(/\r\n/g, "\n");
    const errors = `${output}\n${stderr ?? ""}`.split(/\r?\n/).filter((line) =>
      /^\s*(?:Error\b|Fatal\b|Exception\b|Caused by:|[\w.$]+(?:Exception|Error):)/i.test(line));
    const fail = (reason) => {
      if (stdout) console.error(stdout.trimEnd());
      if (stderr) console.error(stderr.trimEnd());
      throw new Error(`${label}: ${reason} (exit ${status ?? signal ?? "unavailable"})`);
    };
    if (error || signal) fail(error?.message ?? `Java terminated by ${signal}`);

    if (violation) {
      const expected = `Error: Invariant ${violation} is violated.`;
      const header = "Error: The behavior up to this point is:";
      const headerIndex = output.indexOf(`\n${header}\n`);
      const trace = headerIndex < 0 ? "" : output.slice(headerIndex + header.length + 2)
        .split(/^(?:\d[\d,]* states generated,|The depth of the complete state graph|Finished in )/m, 1)[0];
      const states = [...trace.matchAll(/^State (\d+): ([^\n]+)$/gm)];
      if (status !== 12 || !output.split("\n").includes(expected) ||
          errors.length !== 2 || errors[0] !== expected || errors[1] !== header ||
          states.length < 2 || !states.every((state, index) => Number(state[1]) === index + 1)) {
        fail(`expected only invariant ${violation} to fail, with a counterexample`);
      }
      const actions = states.map(([, , action]) => action.replace(/\s+line \d+.*$/, ">"));
      const actionNames = new Set(actions.map((action) => /^<([A-Za-z][A-Za-z0-9_]*)(?=[(>])/.exec(action)?.[1]));
      const missing = requiredActions.filter((action) => !actionNames.has(action));
      if (missing.length) fail(`counterexample missing required actions: ${missing.join(", ")}`);
      const result = coverage ? "coverage witness reached" : `${violation} violated`;
      console.log(`${label}: ${result} (${actions.join(" -> ")})`);
      if (fullTrace) console.log(trace.trimEnd());
      return;
    }

    const stats = [...output.matchAll(/^(\d[\d,]*) states generated, (\d[\d,]*) distinct states found, (\d[\d,]*) states left on queue\.$/gm)];
    const [, generated, distinct, queued] = stats[0] ?? [];
    const count = (value) => Number(value?.replaceAll(",", ""));
    if (status !== 0 || errors.length ||
        !/^Model checking completed\. No error has been found\.$/m.test(output) ||
        stats.length !== 1 || !(count(distinct) > 1 && count(generated) >= count(distinct) && count(queued) === 0)) {
      fail("expected a completed safety check with multiple distinct states and an empty queue");
    }
    console.log(`${label}: passed (${distinct} distinct states)`);
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
}

try {
  const args = process.argv.slice(2);
  if (args.length && (args.length !== 1 || args[0] !== "--trace")) {
    throw new Error("usage: node scripts/check-session-model.mjs [--trace]");
  }
  const { TLA2TOOLS_JAR, JAVA_HOME } = process.env;
  if (!TLA2TOOLS_JAR?.trim()) throw new Error("TLA2TOOLS_JAR must point to a local TLC jar");
  const java = JAVA_HOME ? resolve(JAVA_HOME, "bin", "java") : "java";
  const jar = resolve(TLA2TOOLS_JAR);
  for (const check of readChecks()) runCheck(check, java, jar, args.length === 1);
} catch (error) {
  console.error(`check-session-model: ${error.message}`);
  process.exitCode = 1;
}
