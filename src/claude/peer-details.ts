import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { AgentDiagnostics } from "../core/agent-diagnostics.js";
import type { RedisClient } from "../mcp-server/redis-client.js";
import { stableToolError, toolResult } from "../mcp-server/tool-result.js";

export function registerClaudePeerDetails(server: McpServer, client: RedisClient): void {
  const diagnostics = new AgentDiagnostics(client.adapterConnection);
  server.registerTool("get_agent_details", {
    description: "[safety: readonly] Inspect an exact mailbox's registration, observed binding and queue counts. Native wake readiness requires separate verification.",
    inputSchema: z.object({ agent: z.string().min(1).max(500) }).strict(),
    annotations: { readOnlyHint: true },
  }, async ({ agent }) => {
    try {
      client.requireRegistered();
      const details = await diagnostics.details(agent);
      return toolResult({ ...details,
        activation_ready: details.online ? null : details.activation_ready,
        readiness_evidence: "lease_observation_only",
      });
    } catch (error) {
      return stableToolError(error);
    }
  });
}
