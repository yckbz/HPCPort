import { execFile, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { access, mkdir, mkdtemp, open, readFile, rename, rm, writeFile } from "node:fs/promises";
import { basename, delimiter, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

const execute = promisify(execFile);
const packageDir = fileURLToPath(new URL("./", import.meta.url));
const protocol = 6;
const healthTimeoutMs = 1200;
const staleRecheckMs = 60000;
const launchTimeoutMs = 15000;
const stopTimeoutMs = 15000;
const depInstallTimeoutMs = 300000;
// A launched service that exits at once may have lost to a concurrent launch; wait briefly for that one.
const exitGraceMs = 2000;
// A service started without build.json records no build.
const sameBuild = (running, expected) => (running ?? null) === (expected ?? null);
const inheritedVariables = [
  "PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE",
  "TERM", "TZ", "SSH_AUTH_SOCK",
];
const pipVariables = [
  ...inheritedVariables,
  "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
  "http_proxy", "https_proxy", "all_proxy", "no_proxy",
  "PIP_INDEX_URL", "PIP_EXTRA_INDEX_URL", "PIP_TRUSTED_HOST",
  "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE",
];

export class Engine {
  constructor({ data, legacy, python, signal, packageRoot = packageDir }) {
    this.data = data;
    this.legacy = legacy;
    this.resolvePython = python;
    this.signal = signal;
    this.packageRoot = packageRoot;
  }

  pythonAbi(runtime) {
    if (this.probedAbi?.python !== runtime.python) {
      const inherited = Object.fromEntries(inheritedVariables
        .filter(key => process.env[key] !== undefined)
        .map(key => [key, process.env[key]]));
      const env = {
        ...inherited,
        ...runtime.env,
        PYTHONNOUSERSITE: "1",
        PYTHONDONTWRITEBYTECODE: "1",
      };
      delete env.PYTHONPATH;
      const promise = execute(runtime.python, [
        "-B", "-c", "import sys, sysconfig; print(sys.implementation.cache_tag, sysconfig.get_platform())",
      ], {
        env, cwd: this.packageRoot, signal: this.signal, timeout: 15000,
      }).then(({ stdout }) => {
        const abi = stdout.trim();
        if (!abi) throw new Error("Unable to identify the managed Python ABI.");
        return abi;
      }).catch(error => {
        if (this.probedAbi?.promise === promise) this.probedAbi = undefined;
        throw error;
      });
      this.probedAbi = { python: runtime.python, promise };
    }
    return this.probedAbi.promise;
  }

  async ensureDependencies(runtime) {
    const lockPath = join(this.packageRoot, "requirements.lock");
    let lock;
    try {
      lock = await readFile(lockPath);
    } catch (error) {
      if (error.code === "ENOENT") return undefined;
      throw error;
    }
    // Store cached wheels beside this.data (never inside it) so first-time initialize_data()
    // still sees a clean destination path, and key by lockfile, runtime path and Python ABI.
    const abi = await this.pythonAbi(runtime);
    const key = createHash("sha256")
      .update(lock).update("\0").update(runtime.python).update("\0").update(abi)
      .digest("hex").slice(0, 16);
    const root = join(dirname(this.data), "hpcport-deps");
    const target = join(root, key);
    const ready = join(target, ".ready");
    try {
      await access(ready);
      return target;
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    if (this.preparingDeps?.key !== key) {
      const promise = this.installDependencies(runtime, lockPath, root, target, ready).finally(() => {
        if (this.preparingDeps?.promise === promise) this.preparingDeps = undefined;
      });
      this.preparingDeps = { key, promise };
    }
    return this.preparingDeps.promise;
  }

  async installDependencies(runtime, lockPath, root, target, ready) {
    await mkdir(root, { mode: 0o700, recursive: true });
    const staging = await mkdtemp(join(root, `.installing-${basename(target)}-`));
    try {
      const inherited = Object.fromEntries(pipVariables
        .filter(key => process.env[key] !== undefined)
        .map(key => [key, process.env[key]]));
      const env = {
        ...inherited,
        ...runtime.env,
        PYTHONNOUSERSITE: "1",
        PYTHONDONTWRITEBYTECODE: "1",
      };
      delete env.PYTHONPATH;
      await execute(runtime.python, [
        "-m", "pip", "install",
        "--disable-pip-version-check", "--no-input", "--no-deps",
        "--only-binary", ":all:", "--require-hashes", "--no-compile",
        "--target", staging, "-r", lockPath,
      ], {
        env, cwd: this.packageRoot, signal: this.signal, timeout: depInstallTimeoutMs,
        maxBuffer: 16 * 1024 * 1024,
      }).catch(error => {
        this.signal.throwIfAborted();
        const detail = (error.stderr || error.stdout || error.message || "").trim().split("\n").slice(-3).join(" | ");
        throw new Error(`Unable to install HPCPort Python dependencies${detail ? `: ${detail.slice(-300)}` : "."}`);
      });
      await writeFile(join(staging, ".ready"), "ok\n", { mode: 0o600 });
      try {
        await rename(staging, target);
      } catch (error) {
        if (error.code !== "EEXIST" && error.code !== "ENOTEMPTY" && error.code !== "EACCES") throw error;
        await access(ready);
      }
      return target;
    } finally {
      await rm(staging, { recursive: true, force: true }).catch(() => {});
    }
  }

  async python() {
    this.resolving ??= this.resolvePython().catch(error => {
      this.resolving = undefined;
      throw error;
    });
    const runtime = await this.resolving;
    const dependencies = await this.ensureDependencies(runtime);
    const inherited = Object.fromEntries(inheritedVariables
      .filter(key => process.env[key] !== undefined)
      .map(key => [key, process.env[key]]));
    const pythonPath = [join(this.packageRoot, "python"), ...(dependencies ? [dependencies] : [])].join(delimiter);
    return {
      python: runtime.python,
      env: {
        ...inherited,
        ...runtime.env,
        PYTHONPATH: pythonPath,
        PYTHONNOUSERSITE: "1",
        PYTHONDONTWRITEBYTECODE: "1",
        HPCPORT_HOME: this.data,
      },
    };
  }

  args(action) {
    return ["-B", "-m", "hpcport.scix", action, "--data", this.data, "--source", this.legacy];
  }

  async setup(action, options = []) {
    const { python, env } = await this.python();
    const result = await execute(python, [...this.args(action), ...options], {
      env, cwd: this.packageRoot, signal: this.signal, timeout: 60000,
    }).catch(error => {
      if (error.stdout) {
        const answer = JSON.parse(error.stdout);
        if (answer.error) throw new Error(answer.error);
      }
      throw new Error("Unable to prepare the HPCPort data directory.");
    });
    return JSON.parse(result.stdout);
  }

  // The bundle identity written by build.py. A running service from another bundle is replaced.
  build() {
    this.buildRead ??= readFile(join(this.packageRoot, "build.json"), "utf8").then(
      text => JSON.parse(text).build,
      error => { if (error.code === "ENOENT") return undefined; throw error; });
    return this.buildRead;
  }

  // Reuse the connected service until a request finds it gone. A service from another bundle
  // that could not be replaced yet is used for a while, then replacement is tried again.
  endpoint() {
    const current = this.current;
    if (current && !(current.stale && Date.now() >= current.recheck)) return Promise.resolve(current.endpoint);
    this.connecting ??= this.connect().then(result => {
      this.current = { ...result, recheck: Date.now() + staleRecheckMs };
      return result.endpoint;
    }).finally(() => { this.connecting = undefined; });
    return this.connecting;
  }

  forget(endpoint) {
    if (this.current?.endpoint === endpoint) this.current = undefined;
  }

  async initialized() {
    try {
      await access(join(this.data, ".scix-initialized"));
      return true;
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
      return false;
    }
  }

  // Returns undefined when no service answers, { endpoint, ready: false } while the recorded
  // service is too busy to answer its health check, and { endpoint, ready: true } otherwise.
  async existing() {
    let endpoint;
    try {
      endpoint = JSON.parse(await readFile(join(this.data, "run", "scix.json"), "utf8"));
    } catch (error) {
      if (error.code === "ENOENT" || error instanceof SyntaxError) return undefined;
      throw error;
    }
    try {
      const response = await this.fetch(endpoint, "/api/health", {
        signal: AbortSignal.timeout(healthTimeoutMs),
      });
      await response.body?.cancel();
      return response.ok ? { endpoint, ready: true } : undefined;
    } catch (error) {
      this.signal.throwIfAborted();
      // A service that is starting or busy accepts the connection but answers late.
      return error.name === "TimeoutError" ? { endpoint, ready: false } : undefined;
    }
  }

  async launch() {
    if (!(await this.initialized())) throw new Error("Open the HPCPort workbench and choose how to set up its data.");
    const { python, env } = await this.python();
    const build = await this.build();
    await mkdir(join(this.data, "run"), { mode: 0o700, recursive: true });
    const log = await open(join(this.data, "run", "scix.log"), "a", 0o600);
    const launched = { error: undefined, exitedAt: undefined };
    try {
      const child = spawn(python, [...this.args("serve"), ...(build ? ["--build", build] : [])], {
        env, cwd: this.packageRoot, detached: true, stdio: ["ignore", log.fd, log.fd],
      });
      child.once("error", error => { launched.error = error; });
      child.once("exit", () => { launched.exitedAt = Date.now(); });
      child.unref();
    } finally {
      await log.close();
    }
    return launched;
  }

  async connect() {
    const build = await this.build();
    let expires = Date.now() + launchTimeoutMs;
    let launched;
    const start = async () => {
      launched = await this.launch();
      // Replacing the previous service and resolving Python do not use up the start-up time.
      expires = Math.max(expires, Date.now() + launchTimeoutMs);
    };
    for (;;) {
      this.signal.throwIfAborted();
      if (launched?.error) throw new Error("Unable to launch the bundled HPCPort service.");
      const running = await this.existing();
      if (running?.ready) {
        const { endpoint } = running;
        if (endpoint.protocol === protocol && sameBuild(endpoint.build, build)) return { endpoint };
        if (!launched) {
          // A service of the same protocol keeps serving while it cannot be replaced yet.
          const compatible = endpoint.protocol === protocol;
          if (!(await this.replaceEngine(endpoint, compatible))) return { endpoint, stale: true };
          await start();
        }
      } else if (!running && !launched) {
        await start();
      }
      if (launched?.exitedAt !== undefined && !running?.ready && Date.now() - launched.exitedAt >= exitGraceMs) {
        throw new Error(`The bundled HPCPort service stopped while starting. See ${join(this.data, "run", "scix.log")}.`);
      }
      if (Date.now() >= expires) {
        throw new Error(running && !running.ready
          ? "The HPCPort service is still starting. Try again shortly."
          : "The bundled HPCPort service did not become ready.");
      }
      await delay(150, undefined, { signal: this.signal });
    }
  }

  // Stops a service from another bundle. Returns false instead when file transfers are
  // running and the caller can keep using the service.
  async replaceEngine(endpoint, deferrable = false) {
    const response = await this.fetch(endpoint, "/api/ops?all=1");
    if (!response.ok) throw new Error("Cannot verify that the HPCPort plugin service is ready to update.");
    const { ops } = await response.json();
    if (ops.some(op => op.kind === "transfer" && op.state === "running")) {
      if (deferrable) return false;
      throw new Error("HPCPort will finish updating after the running file transfers end.");
    }
    const { stdout: listener } = await execute("/usr/sbin/lsof", [
      "-a", "-ti", `TCP:${endpoint.port}`, "-sTCP:LISTEN",
    ], { signal: this.signal, timeout: 3000 });
    const pid = Number(listener.trim());
    if (!Number.isSafeInteger(pid) || pid <= 1) throw new Error("Unable to identify the HPCPort plugin service.");
    const { stdout: command } = await execute("/bin/ps", [
      "-ww", "-p", String(pid), "-o", "command=",
    ], { signal: this.signal, timeout: 3000 });
    if (!command.includes(` -m hpcport.scix serve --data ${this.data} --source `)) {
      throw new Error("The listener is outside this HPCPort plugin data directory.");
    }
    this.forget(endpoint);
    process.kill(pid, "SIGTERM");
    // The service closes its port before it finishes open connections and releases its
    // instance lock, so wait for the process itself to end before starting another.
    const alive = () => {
      try {
        process.kill(pid, 0);
        return true;
      } catch (error) {
        if (error.code === "ESRCH") return false;
        if (error.code === "EPERM") return true;
        throw error;
      }
    };
    const expires = Date.now() + stopTimeoutMs;
    while (Date.now() < expires) {
      if (!alive()) return true;
      await delay(150, undefined, { signal: this.signal });
    }
    throw new Error("The previous HPCPort plugin service is still stopping.");
  }

  fetch(endpoint, path, options = {}) {
    const { port, token } = endpoint;
    if (!Number.isInteger(port) || port < 1 || port > 65535 || typeof token !== "string") {
      throw new Error("Invalid HPCPort service endpoint.");
    }
    const signal = options.signal ? AbortSignal.any([this.signal, options.signal]) : this.signal;
    return fetch(new URL(path, `http://127.0.0.1:${port}`), {
      ...options, signal, redirect: "error",
      headers: { ...options.headers, "x-hpcport-desktop": token },
    });
  }

  // Sends a request to the connected service. When the service is gone (connection refused)
  // or another service now holds its port (401), it reconnects and sends the request once more:
  // in both cases the first request was not processed.
  async exchange(path, options = {}) {
    for (let retry = true; ; retry = false) {
      const endpoint = await this.endpoint();
      let response;
      try {
        response = await this.fetch(endpoint, path, options);
      } catch (error) {
        if (error.name !== "AbortError" && error.name !== "TimeoutError") this.forget(endpoint);
        if (retry && error.cause?.code === "ECONNREFUSED") continue;
        throw error;
      }
      if (response.status === 401 && retry) {
        await response.body?.cancel();
        this.forget(endpoint);
        continue;
      }
      return { endpoint, response };
    }
  }

  async request(path, options) {
    return (await this.exchange(path, options)).response;
  }

  async rpc(method, params, { cwd, owner, callId, signal } = {}) {
    const { endpoint, response: transport } = await this.exchange("/mcp", {
      method: "POST", signal,
      headers: { "content-type": "application/json", accept: "application/json, text/event-stream" },
      body: JSON.stringify({
        jsonrpc: "2.0", id: 1, method: "initialize", params: {
          protocolVersion: "2025-11-25", capabilities: {},
          clientInfo: { name: "HPCPort SciX", version: "0.5.0" },
        },
      }),
    });
    if (!transport.ok) throw new Error(`HPCPort handshake returned HTTP ${transport.status}.`);
    const initialized = await transport.json();
    if (initialized.error) throw new Error(initialized.error.message);
    const session = transport.headers.get("mcp-session-id");
    if (!session) throw new Error("HPCPort did not issue a tool session ID.");
    const headers = {
      "content-type": "application/json", accept: "application/json, text/event-stream",
      "mcp-session-id": session, "mcp-protocol-version": initialized.result.protocolVersion,
      ...(cwd && { "x-hpcport-cwd-encoded": encodeURIComponent(cwd) }),
      ...(owner && { "x-hpcport-client": owner }),
      ...(callId && { "x-hpcport-scix-call": encodeURIComponent(callId) }),
    };
    const send = (request, signal) => this.fetch(endpoint, "/mcp", {
      method: "POST", headers, signal, body: JSON.stringify({ jsonrpc: "2.0", ...request }),
    });
    try {
      const notice = await send({ method: "notifications/initialized" }, signal);
      if (!notice.ok) throw new Error("Unable to initialize the HPCPort tool session.");
      const response = await send({ id: 2, method, params }, signal);
      if (!response.ok) throw new Error(`HPCPort returned HTTP ${response.status}.`);
      const reply = await response.json();
      if (reply.error) throw new Error(reply.error.message);
      return reply.result;
    } finally {
      await this.fetch(endpoint, "/mcp", {
        method: "DELETE", headers, signal: AbortSignal.timeout(1500),
      }).then(response => response.body?.cancel()).catch(() => {});
    }
  }
}
