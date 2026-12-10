import { randomBytes, timingSafeEqual } from "node:crypto";
import { homedir } from "node:os";
import { isAbsolute, join } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { defineTool } from "@deepseek-ai/dsh-tools";
import { Engine } from "./engine.js";
import { deliver } from "./notifications.js";
import { toolDefinitions } from "./tools.generated.js";

export const inject = ["tools", "webServer", "workingDirectory"];

const base = "/hpcport-workbench";
const prefix = "hpcport_";
const changedTools = new Set(["submit", "remote_exec", "transfer", "wait_for"]);

function json(response, status, value) {
  response.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
  response.end(JSON.stringify(value));
}

async function buffer(request) {
  const chunks = [];
  let bytes = 0;
  for await (const data of request) {
    bytes += data.length;
    if (bytes > 2 * 1024 * 1024) throw new Error("The HPCPort request is too large.");
    chunks.push(data);
  }
  return Buffer.concat(chunks);
}

function sameSecret(value, secret) {
  if (typeof value !== "string") return false;
  const sent = Buffer.from(value);
  const expected = Buffer.from(secret);
  return sent.length === expected.length && timingSafeEqual(sent, expected);
}

function allowedDashboardPath(path) {
  if (path === "/" || /^\/static\/(app\.js|app\.css|i18n\.js)$/.test(path)) return true;
  return /^\/api\/(state|events|auth\/status|config|projects(?:\/[A-Za-z0-9._-]+(?:\/retirement|\/mcp-snippets|\/clusters(?:\/[A-Za-z0-9._-]+)?)?)?|presets(?:\/[A-Za-z0-9._-]+(?:\/test|\/restore)?)?|jobs(?:\/[A-Za-z0-9._-]+\/[A-Za-z0-9._-]+)?|job\/[0-9]+\/files|cancel|poll|ops(?:\/[0-9]+\/(?:output|stop))?|approvals(?:\/[0-9]+\/(?:approve|reject))?|standing\/[A-Za-z0-9._-]+|audit)$/.test(path);
}

function dashboardResponse(upstream, downstream) {
  const type = upstream.headers.get("content-type");
  downstream.writeHead(upstream.status, {
    ...(type && { "content-type": type }),
    "cache-control": "no-store",
    "referrer-policy": "no-referrer",
  });
}

function toolDescription(name, description) {
  if (name === "wait_for") return "Register a durable background wait for batch and operation groups. Returns immediately. Member cards update independently. The wait wakes this conversation once when its condition is met, its deadline passes, or an explicitly set failure threshold is crossed.";
  if (name === "submit") return "Submit existing Slurm scripts under a batch and attach the batch to this conversation. " +
    "If approval is needed, the job card shows the request and the submission proceeds automatically after the user approves. " +
    "Use the project's approved server and writable working directory. Include resource and time directives in the scripts.";
  if (name === "remote_exec" || name === "transfer") return description + " SciX defaults to background execution. A pending approval is reported to this conversation when decided.";
  return description;
}

function modelOptions(name, schema) {
  function nativeSchema(property) {
    if (property.$ref) {
      const definition = schema.$defs?.[property.$ref.replace("#/$defs/", "")];
      if (!definition) throw new Error(`Unknown schema reference: ${property.$ref}`);
      return nativeSchema(definition);
    }
    const { anyOf, items, properties, required, additionalProperties } = property;
    const result = Object.fromEntries(["type", "description", "title", "default", "enum", "const"]
      .filter(key => Object.hasOwn(property, key)).map(key => [key, property[key]]));
    if (anyOf) result.oneOf = anyOf.map(nativeSchema);
    if (items) result.items = nativeSchema(items);
    if (property.type === "object") {
      result.additionalProperties = additionalProperties !== false;
      if (properties) {
        result.properties = Object.fromEntries(Object.entries(properties).map(([key, value]) =>
          [key, { ...nativeSchema(value), ...(required?.includes(key) && { required: true }) }]));
      }
    }
    if (!result.type && !result.oneOf) result.type = "json";
    return result;
  }
  const parameters = nativeSchema(schema).properties ?? {};
  delete parameters.ctx;
  if (name === "wait_for" || name === "submit") delete parameters.wait_s;
  if (name === "remote_exec" || name === "transfer") {
    parameters.background = { type: "boolean", description: "Run asynchronously. Default true.", default: true };
  }
  return parameters;
}

export function apply(ctx) {
  const pluginHome = process.env.DSH_HOME;
  if (!pluginHome || !isAbsolute(pluginHome)) throw new Error("SciX did not supply a plugin data directory.");
  const stop = new AbortController();
  const engine = new Engine({
    data: join(pluginHome, "hpcport"),
    legacy: process.env.HPCPORT_HOME || join(homedir(), ".hpcport"),
    signal: stop.signal,
    async python() {
      const managed = ctx.get("brainPython");
      if (!managed) throw new Error("This SciX installation has no managed Python runtime.");
      return managed.resolve({ signal: stop.signal });
    },
  });
  const dashboardToken = randomBytes(32).toString("hex");
  let dashboardRequest;
  let deliveryError;
  let setupStatus;

  function prepareStorage() {
    setupStatus ??= (async () => {
      if (await engine.initialized()) return { initialized: true };
      const state = await engine.setup("discover");
      return state.initialized || state.available ? state : engine.setup("initialize");
    })().finally(() => { setupStatus = undefined; });
    return setupStatus;
  }

  async function authorizedSession(sessionId) {
    const access = ctx.get("brainSessionAccess");
    const store = ctx.get("brainStore");
    if (!access || !store) return undefined;
    const admission = await access([sessionId]);
    if (!admission.scope || !admission.sessionIds.includes(sessionId)) return undefined;
    const session = await store.readSession(sessionId);
    return session?.kind === "user" && !session.parent ? session : undefined;
  }

  ctx.effect(() => () => stop.abort());
  ctx.effect(() => ctx.webServer.register({
    kind: "prefix",
    path: base,
    async handler(request, response) {
      const url = new URL(request.url, "http://scix.invalid");
      const path = url.pathname.slice(base.length) || "/";
      try {
        if (path === "/navigation" && request.method === "GET") {
          return json(response, 200, { request: dashboardRequest, deliveryError });
        }
        if (path === "/setup" && request.method === "GET") {
          const state = await prepareStorage();
          return json(response, 200, { ...state, csrf: dashboardToken });
        }
        if (path === "/setup" && request.method === "POST") {
          if (!sameSecret(request.headers["x-hpcport-panel"], dashboardToken)) {
            return json(response, 403, { error: "Open the HPCPort workbench to set up its data." });
          }
          const { choice } = JSON.parse(await buffer(request));
          if (choice !== "import" && choice !== "new") return json(response, 400, { error: "Choose import or new." });
          return json(response, 200, await engine.setup("initialize", choice === "import" ? ["--import-existing"] : []));
        }
        if (path === "/projects" && request.method === "GET") {
          if (!(await engine.initialized())) return json(response, 200, { projects: [] });
          const cwd = url.searchParams.get("cwd");
          const upstream = await engine.request(cwd
            ? `/scix/projects?${new URLSearchParams({ cwd })}`
            : "/scix/projects");
          if (!upstream.ok) return json(response, upstream.status, await upstream.json());
          return json(response, 200, await upstream.json());
        }
        if (path === "/updates" && request.method === "GET") {
          const upstream = await engine.request("/scix/updates");
          return json(response, upstream.status, await upstream.json());
        }
        if (["/card", "/card/logs", "/card/decision"].includes(path)) {
          const sessionId = url.searchParams.get("session");
          const callId = url.searchParams.get("call");
          if (!sessionId || !callId || callId.length > 512 || !(await authorizedSession(sessionId))) {
            return json(response, 404, { error: "HPCPort job card not found in this conversation." });
          }
          const decision = path === "/card/decision";
          if (request.method !== (decision ? "POST" : "GET")) {
            return json(response, 405, { error: "Method not allowed." });
          }
          if (decision && !sameSecret(request.headers["x-hpcport-panel"], dashboardToken)) {
            return json(response, 403, { error: "Review the approval on the HPCPort job card." });
          }
          const abort = new AbortController();
          response.once("close", () => abort.abort());
          const upstream = await engine.request(`/scix${path}${url.search}`, {
            method: request.method, signal: abort.signal,
            ...(decision && {
              headers: { "content-type": "application/json", "x-hpcport-ui": "1" },
              body: JSON.stringify({ comment: "" }),
            }),
          });
          const result = await upstream.json();
          return json(response, upstream.status, path === "/card" && upstream.ok && result.approval?.state === "pending"
            ? { ...result, csrf: dashboardToken } : result);
        }
        if (!allowedDashboardPath(path)) return json(response, 404, { error: "Not found." });
        if (request.method !== "GET" && (!sameSecret(request.headers["x-hpcport-panel"], dashboardToken) ||
              request.headers["x-hpcport-ui"] !== "1")) {
          return json(response, 403, { error: "Make this change from the HPCPort workbench." });
        }
        const abort = new AbortController();
        response.once("close", () => abort.abort());
        const upstream = await engine.request(path + url.search, {
          method: request.method, signal: abort.signal,
          headers: request.method === "GET" ? {} : {
            "content-type": "application/json", "x-hpcport-ui": "1",
          },
          ...(request.method !== "GET" && { body: await buffer(request) }),
        });
        if (path === "/" && upstream.ok) {
          const html = (await upstream.text()).replaceAll('"/static/', `"${base}/static/`)
            .replace("<head>", `<head><meta name="hpcport-desktop" content="${dashboardToken}">`);
          dashboardResponse(upstream, response);
          return response.end(html);
        }
        dashboardResponse(upstream, response);
        if (upstream.body) return await pipeline(Readable.fromWeb(upstream.body), response);
        response.end();
      } catch (error) {
        if (!response.headersSent && !response.destroyed) json(response, 409, { error: error.message });
      }
    },
  }));

  for (const { name, description, inputSchema } of toolDefinitions) {
    ctx.tools.register(defineTool({
      name: prefix + name,
      description: toolDescription(name, description),
      parameters: modelOptions(name, inputSchema),
      output: {
        schema: {
          type: "object",
          additionalProperties: false,
          properties: {
            text: { type: "string", required: true },
            hpcportOutcomes: { type: "array", items: { type: "string" }, required: true },
          },
        },
        render: (_args, result) => [{ type: "text", text: result.text }],
        presentationMeta: (_args, result) => ({ hpcportOutcomes: result.hpcportOutcomes }),
      },
      async execute(params, exec) {
        if (!exec.agent || !ctx.get("agents")?.roots().includes(exec.agent)) {
          throw new Error("HPCPort needs a root SciX project conversation.");
        }
        if (name === "open_dashboard") {
          dashboardRequest = {
            id: randomBytes(8).toString("hex"), tab: params.tab ?? "approvals", createdAt: Date.now(),
            sessionId: exec.agent.id,
          };
          return { text: "Requested the HPCPort workbench in SciX.", hpcportOutcomes: [] };
        }
        const cwd = ctx.workingDirectory.get(exec.agent.session);
        if (!cwd) throw new Error("Open a SciX local project to use HPCPort.");
        await prepareStorage();
        const args = { ...params };
        if ((name === "remote_exec" || name === "transfer") && args.background === undefined) args.background = true;
        const result = await engine.rpc("tools/call", { name, arguments: args }, {
          cwd, owner: exec.agent.id, callId: exec.callId, signal: exec.signal,
        });
        const text = result.content.filter(part => part.type === "text").map(part => part.text).join("\n");
        if (result.isError && !changedTools.has(name)) throw new Error(text);
        return { text, hpcportOutcomes: result._meta?.hpcportOutcomes ?? [] };
      },
    }));
  }

  let busy = false;
  async function deliveryEvents(sessionId) {
    const query = sessionId ? `?${new URLSearchParams({ session: sessionId })}` : "";
    const response = await engine.request(`/scix/deliveries${query}`);
    if (!response.ok) throw new Error(`HPCPort delivery query failed with HTTP ${response.status}.`);
    return response.json();
  }

  const pump = async () => {
    if (busy || stop.signal.aborted) return;
    busy = true;
    try {
      if (!(await engine.initialized())) return;
      const sessions = new Set((await deliveryEvents()).map(event => event.session_key));
      let problem;
      for (const session of sessions) {
        try {
          const ids = await deliver(ctx, session, deliveryEvents, stop.signal);
          if (ids.length) {
            const ack = await engine.request("/scix/deliveries", {
              method: "POST", headers: { "content-type": "application/json" },
              body: JSON.stringify(ids),
            });
            if (!ack.ok) throw new Error("Unable to acknowledge the HPCPort status events.");
          }
        } catch (error) {
          problem ??= error.message;
        }
      }
      deliveryError = problem;
    } catch (error) {
      if (!stop.signal.aborted) deliveryError = error.message;
    } finally {
      busy = false;
    }
  };
  ctx.effect(() => {
    const timer = setInterval(pump, 2500);
    timer.unref?.();
    return () => clearInterval(timer);
  });
}
