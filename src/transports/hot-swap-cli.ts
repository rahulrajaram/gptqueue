import { listenRelay } from "./relay-listener.js";
import { readFileSync } from "node:fs";
import { once } from "node:events";
import { configSchema, createRouter, type Slot } from "./hot-swap.js";

const [file, initial] = process.argv.slice(2);
if (!file || (initial !== "blue" && initial !== "green") || process.argv.length !== 4) {
  console.error("usage: node dist/transports/hot-swap-cli.js <config.json> <blue|green>");
  process.exit(2);
}

process.umask(0o077);
const config = configSchema.parse(JSON.parse(readFileSync(file, "utf8")));
const router = createRouter(config, process.env.GPTQUEUE_HTTP_TOKEN);
const select = async (slot: Slot) => {
  await router.select(slot);
  console.log(JSON.stringify({ event: "selected", slot }));
};
const report = async (slot: Slot) => {
  try { console.log(JSON.stringify({ event: "status", slot, ...await router.status(slot) })); }
  catch { console.error(JSON.stringify({ event: "unreachable", slot })); }
};

await select(initial);
router.http.listen(config.listen.port, "127.0.0.1");
await once(router.http, "listening");
if (config.listen.relay) {
  await listenRelay(router.relay, config.listen.relay);
}
console.log(JSON.stringify({ event: "listening", port: config.listen.port }));
const switchTo = (slot: Slot) => {
  void select(slot).catch(() => console.error(JSON.stringify({ event: "switch_failed", slot })));
};
process.on("SIGHUP", () => switchTo("blue"));
process.on("SIGUSR2", () => switchTo("green"));
process.on("SIGWINCH", () => { void report("blue"); void report("green"); });

const stop = () => {
  router.http.close();
  if (router.relay.listening) router.relay.close();
};
process.once("SIGTERM", stop);
process.once("SIGINT", stop);
