# Model checking the GPTQueue session lifecycle

**One safety property still fails at `bdaec76`.** Closing a session while its
name changes through adoption can leave the client claiming an owned session
that Redis has deleted. See [the two reproductions](#open-finding).
The regular checks cover 24 other properties.

## Running the checks

Use Node 24, Java 25 and the TLA+ project's
[TLC v1.8.0 distribution](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0).
The [workflow](../.github/workflows/session-lifecycle.yml) contains the release
URLs and SHA-256 digests. The runner uses the local jar and temporary state
directories. It requires no Redis connection.

```sh
export TLA2TOOLS_JAR=/absolute/path/to/tla2tools.jar
node scripts/check-session-model.mjs
# Include the complete states for each counterexample
node scripts/check-session-model.mjs --trace
```

From the project root with project dependencies and redis-server available,
exercise the TypeScript and embedded Lua against Vitest's private Redis socket.

```sh
npm test -- daemon-session-ownership session-binding-state retired-reconnect exact-retirement unregister-atomicity
```

## Historical comparison

The revision names select **handwritten protocol variants**. They don't load Git
or translate TypeScript. The historical inventory was made separately from
the model authors' source comparisons. TLC searched for action schedules from
Init and Next. No failing schedule is supplied to the checker. This exercise
was informed by the source changes, so it measures the coverage of these models
and properties, not blind bug discovery.

Eight families were identified in the session paths changed by
[PR #8](https://github.com/rahulrajaram/gptqueue/pull/8) and
[PR #9](https://github.com/rahulrajaram/gptqueue/pull/9). The initial properties
covered seven families after correcting modeling assumptions. A targeted
property for stale local completions covered the eighth. Counting each
interleaving as a defect would inflate the result. URL handling, hook behavior
and bugs confined to intermediate review patches are outside this inventory.

| Parent | Defect family | Representative counterexample or check |
|---|---|---|
| `41b1fcf` | Retired name becomes live again | Expire the lease and heartbeat, retire, then refresh a lease or run a timer. |
| `41b1fcf` | Cleanup damages an undo snapshot | Release removes membership after retirement. |
| `41b1fcf` | Adoption completes against the wrong registration | Start adoption on A, finish borrowing B, then install the adoption result against B. |
| `41b1fcf` | Late resume overrides a newer local decision | Added `ResumePreservesNewBinding` after inventory comparison. Release finishes between the read and the continuation. |
| `dd3aec5` | Resume accepts an invalidated address | Read the source, move it on another transport, then publish the stale name. An old timer can also revive its heartbeat. |
| `dd3aec5` | Close clears a different binding | Begin closing A, bind B, then finish closing A. |
| `dd3aec5` | Late reply restarts timers after shutdown | Commit adoption, shut down, then deliver the successful reply. |
| `dd3aec5` | Reconnect replaces a published runtime proof | Publish the replacement and let a reconnect record the previous runtime. A delayed reply can also replace the local mapping. |

### Changes during PR #9 review

Two additional models compare `c606011` with the merge at `bdaec76`.
These targeted checks are separate from the eight-family experiment.

- RegistrationOrder models two calls to RedisClient.register. Starting A
  before B but committing B first used to pair A's held binding with B's
  runtime identity. The merged code stamps declarations at binding commit.
  The model also checks source precedence independently of commit order.
- ConcurrentResumes models reconnectSession on a fresh client. A map shares
  same-turn starts before validation. An earlier candidate must yield while a
  later candidate holds the pending slot, but can still publish after the
  later candidate fails retirement validation and clears the slot.

Replaying the seven corresponding ownership cases on `c606011` produced four
failures. Both reversed-commit cases failed, as did same-session sharing and
recovery after refusal. All seven passed on the merged implementation.

### What CI checks

The [matrix](checks.json) checks 17 historical violations individually so the
first violation cannot hide the next one. A historical failure requires TLC
exit 12, the exact named invariant and a multistate trace containing the
expected actions. Seven properties must hold on `dd3aec5` and three on
`c606011`. The final checks require exhaustive completion with an empty queue.
Five separate coverage runs must reach completed registration and reconnect,
reversed registration commits, successful same-session sharing, supersession
while a replacement is pending, and recovery after refusal. A tool crash,
invalid specification or unexpectedly passing negative control fails the run.

| Model at `bdaec76` | Safety properties | Distinct states | Boundary |
|---|---:|---:|---|
| [SessionLifecycle](SessionLifecycle.tla) | 6 | 13,151 | Two transports, one session, two names, one adoption, one peer reconnect with one retry, one release and one shutdown. |
| [BindingLifecycle](BindingLifecycle.tla) | 8 | 19,963 | One client, two sessions, one resume in flight, at most one close, adoption and release. |
| [RuntimePublication](RuntimePublication.tla) | 3 | 57 | One same-session reconnect and one replacement registration, equal declaration rank and successful Redis operations. |
| [RegistrationOrder](RegistrationOrder.tla) | 4 | 3,114 | Two overlapping successful registrations with distinct names and sessions on one client. |
| [ConcurrentResumes](ConcurrentResumes.tla) | 3 | 2,644 | Two reconnects, two possible session IDs, stable names, monotone retirement and one retry per caller. |

These are separate state spaces. The counts do not describe one combined system.
Quiescent states are expected, so the runner disables deadlock checks. There is
no proof of progress, timeout bounds, or correctness for arbitrary client counts.

## Relating the model to the implementation

- [RedisClient](../src/mcp-server/redis-client.ts) separates Redis execution
  from completion of an async operation. SessionLifecycle preserves FIFO
  command order within a transport. An early model allowed commands on the
  same connection to overtake one another. That trace was discarded.
  `PeerAddressValidAtFinalCheck` concerns the last Redis check. A move after
  validation can still precede local publication. The model allows that order.
- [The binding reducer](../src/mcp-server/session-binding-state.ts) tracks the
  held identity separately from ownership and retained cleanup. BindingLifecycle
  records generation freshness rather than unbounded generation numbers.
  It separates Redis validation from delivery of its result and abstracts cleanup
  failures. ResumeCommitsLiveAddress checks the address at validation time.
- [Continuity recording](../src/core/runtime-continuity.ts) and the reconnect
  guard in RedisClient read and write a proof. RuntimePublication distinguishes
  the Redis value from the locally verified mapping, allowing delayed
  continuations. It excludes expiry, other writers and network failures.
- The [ownership tests](../tests/daemon-session-ownership.test.ts) exercise
  concrete interleavings. Replaying the shutdown trace against `dd3aec5`
  observed a call to startLeaseRefresh after shutdown. The same test on
  `bdaec76` observed no restart or identity notification. These tests check
  correspondence at specific points. A code change requires reviewing the
  models too.

## Open finding

The regular close invariant checks preservation of a different **local**
binding. A stronger invariant also checks the durable record. Both of the
following diagnostics fail on `bdaec76` and are separate from the passing CI
checks. The first command should report TLC exit 12. Run each from the project root.

```sh
(cd formal && java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC \
  -workers 1 -deadlock -noGenerateSpecTE -metadir "$(mktemp -d)" \
  -config CloseDuringAdoption.cfg BindingLifecycle)
```

```sh
GPTQ_CHECK_CLOSE_ADOPTION=1 npm test -- daemon-session-ownership -t 'overlapping close and adoption'
```

Close captures the old address. Adoption moves that session to the target.
[SessionStore.closeSession](../src/core/session-store.ts) resolves the current
name and deletes the record by session ID. The local end transition compares
both name and ID, leaving the adopted binding intact. The final client can
therefore report ownership of a missing session. TLC and the Redis test reach
this state with different delivery orders. The test permits either operation
to win provided a retained binding still matches Redis.

When this is resolved, promote the diagnostic to a regular invariant and remove
the test's environment guard. Keep historical variants unchanged. The
[runner](../scripts/check-session-model.mjs) reads parameterless invariants
after Next, excluding Spec and Diagnostic-prefixed definitions. Update its
coverage counts and the matrix when adding checks.
