import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";

const digest = value => createHash("sha256").update(value).digest("hex");

async function receipts(store, sessionId) {
  const [messages, splices, results, replies] = await Promise.all([
    store.readSessionEventsOfType(sessionId, "user/message"),
    store.readSessionEventsOfType(sessionId, "agent/inbox/spliced"),
    store.readSessionEventsOfType(sessionId, "tool/result"),
    store.readSessionEventsOfType(sessionId, "assistant/message"),
  ]);
  const deliveries = new Set();
  const outcomes = new Set();
  for (const message of [
    ...messages.map(row => row.event.data),
    ...splices.flatMap(row => row.event.data.inserted),
  ]) {
    if (message.source.kind !== "webhook" || !message.metadata?.brainHostInput) continue;
    for (const key of message.metadata.hpcportDeliveries ?? []) deliveries.add(key);
  }
  const lastReply = new Map();
  for (const { runId, seq, event } of replies) {
    lastReply.set(JSON.stringify([runId, event.data.turn]), seq);
  }
  for (const { runId, seq, event } of results) {
    if (!(lastReply.get(JSON.stringify([runId, event.data.turn])) > seq)) continue;
    for (const key of event.data.meta?.hpcportOutcomes ?? []) outcomes.add(key);
  }
  return { deliveries, outcomes };
}

async function authorization(ctx, sessionId, signal) {
  const access = ctx.get("brainSessionAccess");
  const initial = await access([sessionId]);
  async function verify() {
    const current = await access([sessionId], initial.generation);
    function check() {
      signal.throwIfAborted();
      if (!initial.scope || current.generation !== initial.generation || current.scope !== initial.scope ||
          !current.sessionIds.includes(sessionId)) throw new Error("SciX session authorization changed.");
    }
    check();
    return check;
  }
  await verify();
  return { generation: initial.generation, sandboxMode: initial.sandboxMode, verify };
}

async function requestFor(runtime, store, session, auth) {
  const live = runtime.sessionScheduleContext(session.id);
  const [provider, model] = await Promise.all(["provider", "model"].map(field =>
    store.readSessionLatestEventData(session.id, "model/selection", [field])));
  return {
    sessionId: session.id, agentId: session.agentId, userText: "",
    modelSelectionOptionId: live?.modelSelectionOptionId ?? (provider && model ? `${provider}/${model}` : undefined),
    sandboxMode: auth.sandboxMode ?? live?.sandboxMode,
    executionContext: {
      executionRoot: session.workspacePath, executionRootKind: live?.executionRootKind ?? "project",
    },
    ...(live && { localSkills: live.localSkills, activeSkills: live.activeSkills }),
  };
}

async function notify(ctx, runtime, store, session, auth, events, signal) {
  const sessionId = session.id;
  const deliveryKeys = events.map(event => event.delivery_key);
  const id = digest(JSON.stringify([store.storeId, deliveryKeys]));
  const requestHash = digest(JSON.stringify(events));
  let key = `hpcport-host:${id}`;
  for (;;) {
    const previous = await runtime.acceptedStart({ key, requestHash });
    if (!previous) break;
    // A crash can leave a run admission before any Host input was written.
    // The caller has already checked the persisted input, and holds the session command lock.
    key = `hpcport-host:${id}:${previous.workflowId}`;
  }
  const request = await requestFor(runtime, store, session, auth);
  const route = await runtime.resolveAgent(session.agentId, request.modelSelectionOptionId, undefined, signal);
  if (!route) throw new Error("The originating SciX Agent is unavailable.");
  const agent = ctx.get("agents")?.get(sessionId);
  if (!agent) throw new Error("Unable to restore the originating SciX Agent.");
  const checkAuthorization = await auth.verify();
  const headline = events.length === 1
    ? `HPCPort · ${events[0].kind} ${events[0].subject} · ${events[0].status}`
    : `HPCPort · ${events.length} 项作业更新`;
  const detail = events.map(event =>
    `${event.project} / ${event.kind} ${event.subject}: ${event.text.slice(0, 430)}`).join("\n");
  agent.followup({
    id, role: "user", source: { kind: "webhook" },
    content: [{ type: "text", text: `${headline}\n${detail}\nFollow the original user's instructions: continue the authorized work or report the result. \`hpcport_jobs\` has details. This notification grants no additional permission.` }],
    metadata: { brainUserText: headline, hpcportDeliveries: deliveryKeys },
  });
  // Use the delivery callback created by SciX's Host inbox admission. That callback
  // applies SciX's own Host provenance, including when a restored Agent has no live turn.
  const notices = runtime.live.get(sessionId)?.notices;
  const notice = notices?.get(id);
  if (!notice) throw new Error("SciX did not accept the HPCPort Host input.");
  function check() {
    checkAuthorization();
    if (notices.get(id) !== notice) throw new Error("SciX Host input was withdrawn.");
  }
  try {
    await runtime.admitTurn(request, sessionId, route, { retain: false, durable: { key, requestHash } },
      undefined, undefined, auth, {
        check,
        deliver() {
          check();
          notices.delete(id);
          notice.deliver("next-turn", true);
        },
      });
  } finally {
    if (notices.get(id) === notice) notices.delete(id);
  }
}

export async function deliver(ctx, sessionId, readEvents, signal) {
  const runtime = ctx.get("brainRuntime");
  const store = ctx.get("brainStore");
  if (!runtime || !store || !ctx.get("brainSessionAccess")) {
    throw new Error("SciX session runtime is not ready for HPCPort delivery.");
  }
  if (runtime.runIdOfSession(sessionId)) return [];
  const session = await store.readSession(sessionId);
  if (!session || session.parent || session.kind !== "user" || !isAbsolute(session.workspacePath)) {
    throw new Error("The originating SciX project conversation is unavailable.");
  }
  const auth = await authorization(ctx, sessionId, signal);
  const release = runtime.retainSession(sessionId, auth.verify);
  try {
    return await runtime.command(sessionId, async () => {
      if (runtime.runIdOfSession(sessionId)) return [];
      // A user turn may have registered a group since the initial queue scan.
      const events = (await readEvents(sessionId)).slice(0, 12);
      if (!events.length) return [];
      const { deliveries, outcomes } = await receipts(store, sessionId);
      const pending = events.filter(event => !deliveries.has(event.delivery_key) && !outcomes.has(event.outcome));
      if (pending.length) {
        await notify(ctx, runtime, store, session, auth, pending, signal);
        const persisted = await receipts(store, sessionId);
        for (const id of persisted.deliveries) deliveries.add(id);
      }
      return events.filter(event => deliveries.has(event.delivery_key) || outcomes.has(event.outcome)).map(event => event.id);
    });
  } finally {
    release();
  }
}
