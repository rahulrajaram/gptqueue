export type Registration = Readonly<{ name: string; sessionId: string }>;

type Identity = Readonly<{
  name: string | null;
  sessionId: string | null;
  ownership: "owned" | "borrowed" | null;
}>;

export type SessionBindingState = Identity & Readonly<{
  owned: Registration | null;
  retained: readonly Registration[];
  generation: number;
}>;

type BindingEvent =
  | { type: "register"; registration: Registration }
  | { type: "borrow"; registration: Registration }
  | { type: "adopt"; registration: Registration; generation: number | null }
  | { type: "end"; name: string; sessionId: string | null }
  | { type: "release" }
  | { type: "retain"; registration: Registration }
  | { type: "drainRetained" };

export function initialBinding(name: string | null): SessionBindingState {
  return { name, sessionId: null, ownership: null, owned: null, retained: [], generation: 0 };
}

function retain(retained: readonly Registration[], registration: Registration): readonly Registration[] {
  return retained.some((entry) => entry.sessionId === registration.sessionId)
    ? retained : [...retained, registration];
}

function commitOwned(
  state: SessionBindingState, registration: Registration, retained: readonly Registration[],
): SessionBindingState {
  return { ...state, ...registration, ownership: "owned", owned: registration, retained, generation: state.generation + 1 };
}

function commitRegistration(state: SessionBindingState, registration: Registration): SessionBindingState {
  // Same-name re-registration keeps the earlier session alive for teardown.
  const retained = state.owned?.name === registration.name
    ? retain(state.retained, state.owned) : state.retained;
  return commitOwned(state, registration, retained);
}

function completeAdoption(
  state: SessionBindingState, { registration, generation }: Extract<BindingEvent, { type: "adopt" }>,
): SessionBindingState {
  const retained = state.retained.filter((entry) => entry.sessionId !== registration.sessionId);
  // Redis already moved this session. If it is still held locally, update the
  // binding. Otherwise remember it for teardown.
  if (state.generation === generation || state.sessionId === registration.sessionId) {
    return commitOwned(state, registration, retained);
  }
  const owned = state.owned?.sessionId === registration.sessionId ? null : state.owned;
  const ownership = state.ownership === "owned" && owned === null ? null : state.ownership;
  return { ...state, owned, ownership, retained: retain(retained, registration) };
}

function holdsOwnedRegistration(state: SessionBindingState): boolean {
  return state.owned !== null && state.owned.name === state.name && state.owned.sessionId === state.sessionId;
}

export function transitionBinding(state: SessionBindingState, event: BindingEvent): SessionBindingState {
  const generation = state.generation + 1;
  switch (event.type) {
    case "register":
      return commitRegistration(state, event.registration);
    case "borrow":
      return { ...state, ...event.registration, ownership: "borrowed", generation };
    case "adopt":
      return completeAdoption(state, event);
    case "end": {
      // Reconnecting can advance the generation while keeping the session being closed.
      const matches = (entry: Pick<Identity, "name" | "sessionId">) =>
        entry.name === event.name && entry.sessionId === event.sessionId;
      const owned = state.owned && matches(state.owned) ? null : state.owned;
      const retained = state.retained.filter((entry) => !matches(entry));
      if (matches(state)) {
        return { ...state, name: null, sessionId: null, ownership: owned ? "owned" : null, owned, retained, generation };
      }
      if (owned === state.owned && retained.length === state.retained.length) return state;
      const ownership = state.ownership === "owned" && owned === null ? null : state.ownership;
      return { ...state, owned, ownership, retained };
    }
    case "release": {
      const clear = !state.owned || holdsOwnedRegistration(state);
      return {
        ...state, name: clear ? null : state.name, sessionId: clear ? null : state.sessionId,
        ownership: null, owned: null, generation,
      };
    }
    case "retain":
      return { ...state, retained: retain(state.retained, event.registration) };
    case "drainRetained":
      return { ...state, retained: [] };
  }
}
