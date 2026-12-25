# Hot swapping two local releases

Use the optional router for planned upgrades on a single Unix host. It keeps a stable loopback HTTP port and, optionally, a Unix socket for an existing stream relay. New connections move to the selected release. Established relay connections and MCP sessions stay with their original processes, including across HTTP reconnects. A client that stays connected indefinitely can keep the old process alive indefinitely.

## Prepare the host

1. Run each release from its own immutable directory. Keep the router in a third stable directory. Do not point running workers through a moving release symlink. Keep singleton jobs under one owner.
2. Use distinct private endpoints. Configure the same trusted Redis database, compatible queue records and sender proofs, and identical HTTP authentication for both backends. The router reads GPTQUEUE_HTTP_TOKEN for probes. Keep backend ports on loopback. Clients must use the router exclusively.
3. For a relay, start a separate listener per release under a private directory, with each relay loading its own release. Omit all three relay properties for HTTP only. Use distinct real socket paths without symlink aliases.
4. Plan one coordinated migration of the original public endpoints. Direct connections already owned by another listener cannot be transferred. Move clients once or drain them before reusing those endpoints. Subsequent upgrades leave the router running.

Example router.json for a host running two HTTP servers on ports 18101 and 18102:

```json
{
  "listen": { "port": 8101, "relay": "/run/user/1000/queue/front.sock" },
  "blue": { "port": 18101, "relay": "/run/user/1000/queue/blue.sock" },
  "green": { "port": 18102, "relay": "/run/user/1000/queue/green.sock" }
}
```

Build with npm run build. Start with the desired initial release and supervise the process. Record the chosen slot in the supervisor's startup command after each successful switch.

```sh
node dist/transports/hot-swap-cli.js router.json blue
```

Wait for the listening event. The stable MCP endpoint in this example is http://127.0.0.1:8101/mcp. Treat the entire MCP transport ID as opaque and private. The router tags it with the slot and strips that tag upstream. GPTQueue mailbox session IDs, messages and claim IDs pass through unchanged.

## Upgrade and roll back

Start the candidate on the inactive endpoints after the previous occupants have drained. Verify compatibility against the same Redis database before switching. With router_pid set to the router's PID, send one signal and wait for the result in its log before sending another.

| Command | Effect |
| --- | --- |
| `kill -USR2 "$router_pid"` | Select green |
| `kill -HUP "$router_pid"` | Select blue |
| `kill -WINCH "$router_pid"` | Report both slots and fence a fully drained inactive slot |

Selection probes HTTP health, authentication when configured, MCP initialization, a read-only Redis-backed agent listing, probe session termination and optional relay connectivity. It does not prove both servers use the same Redis database or that the external relay speaks the intended application protocol. Test those in staging. A switch_failed event leaves existing routing intact. A selected event changes routing for new work. To roll back, select the previous healthy slot. Sessions opened on the candidate still drain there.

After a switch, request status. Only stop an inactive slot after a fresh status event reports drained=true, with no intervening switches. An unreachable slot is not proof of drainage. Counts cover HTTP sessions, requests including streams, and relay sockets. Durable claims remain in Redis and follow their normal lease lifecycle. No requests are replayed or claims transferred. Check outstanding work separately before retiring a release with incompatible state.

This mechanism covers planned application changes. It cannot preserve open streams through a router or backend crash, a Redis migration, or a forced restart. The standard runtime activation script still restarts services. Do not use that path on the router or a draining slot.

## Supervised relay restarts

Keep the front socket in an owner-only directory (mode 0700) and use a single supervisor for that endpoint. SIGTERM and SIGINT close the listeners and allow existing connections to finish. After an abrupt exit, startup retries a busy path once only if the socket belongs to this user, the connection is refused, and the file identity is unchanged. An active listener, a regular file, or ambiguous ownership blocks startup. Investigate the conflicting path before retrying.
