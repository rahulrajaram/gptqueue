#!/usr/bin/env node
import { startFromEnv } from "./start.js";

// Direct Redis by default; GPTQUEUE_DAEMON_URL selects daemon mode (see start.ts).
await startFromEnv();
