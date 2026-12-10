window.__ModuleLoader__.load({
  id: "@yckbz/hpcport-scix",
  factory(require) {
    const React = require("react");
    const h = React.createElement;
    const root = "/hpcport-workbench";
    const launcher = "hpcport-conversation";
    const management = "hpcport-workbench";
    const tabs = new Set(["approvals", "jobs", "audit", "settings"]);
    const toolNames = { submit: "Slurm 提交", remote_exec: "远程命令", transfer: "文件传输", wait_for: "后台等待" };
    const labels = {
      pending: "待审批", unapproved: "待审批", approved: "已批准", rejected: "已拒绝",
      queued: "排队中", held: "等待并发名额", running: "运行中", waiting: "等待中",
      done: "已完成", completed: "已完成", failed: "失败", fail: "发现失败",
      submit_failed: "提交失败", lost: "状态丢失", timeout: "超时", cancelled: "已取消",
    };
    const activeStates = new Set(["unapproved", "held", "queued", "running"]);
    const panel = {
      background: "var(--dsw-alias-bg-layer-1)", color: "var(--dsw-alias-label-primary)",
      border: "1px solid var(--dsw-alias-border-l2)", borderRadius: "var(--dsw-radius-md, 8px)",
      padding: "12px 14px", margin: "6px 0", minWidth: 0,
    };
    const page = {
      margin: "0 auto", padding: "48px 28px", maxWidth: 600,
      color: "var(--dsw-alias-label-primary)", fontFamily: "inherit",
    };
    const controls = { display: "flex", alignItems: "center", flexWrap: "wrap", gap: 8 };
    const secondary = { color: "var(--dsw-alias-label-secondary)" };
    const managementStyles = `
      .hpcport-management { display: flex; flex-direction: column; flex: 1; height: 100%; min-height: 0;
        color: var(--dsw-alias-label-primary, CanvasText); background: var(--dsw-alias-bg-base, Canvas); }
      .hpcport-management > header { min-height: 50px; display: flex; align-items: center; gap: 12px;
        padding: 8px 18px; border-bottom: 1px solid var(--dsw-alias-border-l2, ButtonBorder); }
      .hpcport-management > header strong { font-size: 14px; font-weight: 600; letter-spacing: -0.01em; }
      .hpcport-management .hpcport-origin { min-width: 0; overflow: hidden; text-overflow: ellipsis;
        white-space: nowrap; color: var(--dsw-alias-label-secondary, GrayText); font-size: 12px; }
      .hpcport-back { appearance: none; display: grid; place-items: center; inline-size: 34px;
        block-size: 34px; flex: 0 0 34px; padding: 0; border: 0; border-radius: 50%;
        color: inherit; cursor: pointer; background: var(--dsw-alias-bg-layer-2, ButtonFace); }
      .hpcport-back::before { content: ''; width: 8px; height: 8px; border-left: 1.75px solid currentColor;
        border-bottom: 1.75px solid currentColor; transform: translateX(1px) rotate(45deg); }
      .hpcport-back:hover { background: var(--dsw-alias-interactive-bg-hover, ButtonFace); }
      .hpcport-back:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary, Highlight); outline-offset: 2px; }
      .hpcport-management > iframe { flex: 1; min-height: 0; width: 100%; border: 0; }
      .hpcport-management > [role="alert"], .hpcport-management > [role="status"] { margin: 12px 18px; }
    `;
    const buttonStyle = {
      font: "inherit", borderRadius: "var(--dsw-radius-sm, 6px)", padding: "4px 9px",
      color: "var(--dsw-alias-label-primary)", background: "var(--dsw-alias-bg-layer-2)",
      border: "1px solid var(--dsw-alias-border-l2)",
    };

    const button = (text, onClick, options) => h("button", {
      type: "button", style: buttonStyle, onClick, ...options,
    }, text);
    const pre = text => h("pre", {
      style: {
        maxHeight: 290, overflow: "auto", whiteSpace: "pre-wrap", overflowWrap: "anywhere",
        padding: 10, margin: "8px 0", background: "var(--dsw-alias-markdown-code-block)",
      },
    }, text);

    async function read(response) {
      const result = await response.json();
      if (!response.ok) {
        const error = new Error(result.error || `HTTP ${response.status}`);
        error.status = response.status;
        throw error;
      }
      return result;
    }

    function query(path, params) {
      return `${root}${path}?${new URLSearchParams(params)}`;
    }

    function approvalText(approval) {
      const detail = approval?.detail;
      if (!detail) return "";
      if (approval.kind === "submit") {
        const submission = detail.submission ?? {};
        return Object.entries(submission.script_texts ?? {})
          .map(([name, script]) => `${name}\n${script}`).join("\n\n");
      }
      if (approval.kind === "permission") {
        const input = detail.input ?? {};
        if (detail.tool === "transfer") return [input.src, input.dst].filter(Boolean).join(" → ");
        return input.command ?? "";
      }
      return "";
    }

    function resultText(block) {
      const parts = block?.message?.content ?? block?.result?.content ?? block?.content;
      return Array.isArray(parts) ?
        parts.filter(part => part.type === "text").map(part => part.text).join("\n") : "";
    }

    function JobCard({ phase, sessionId, callId, block, toolName }) {
      const [card, setCard] = React.useState();
      const [error, setError] = React.useState("");
      const [approval, setApproval] = React.useState();
      const [showApproval, setShowApproval] = React.useState(false);
      const [logs, setLogs] = React.useState();
      const [pending, setPending] = React.useState("");
      const params = { session: sessionId, call: callId };
      const stateUrl = query("/card", params);
      const isResult = phase === "result";

      React.useEffect(() => {
        if (!isResult || !sessionId || !callId) return;
        const stop = new AbortController();
        let timer;
        async function refresh() {
          try {
            const value = await read(await fetch(stateUrl, { signal: stop.signal }));
            if (stop.signal.aborted) return;
            setCard(value);
            if (value.active) timer = setTimeout(refresh, 3500);
          } catch (reason) {
            if (!stop.signal.aborted && reason.status !== 404) {
              setError(reason.message);
              timer = setTimeout(refresh, 5000);
            }
          }
        }
        refresh();
        return () => { stop.abort(); clearTimeout(timer); };
      }, [isResult, sessionId, callId, stateUrl]);

      async function review() {
        if (showApproval) { setShowApproval(false); return; }
        setPending("review");
        setError("");
        try {
          setApproval(await read(await fetch(query("/card", { ...params, approval: "1" }))));
          setShowApproval(true);
        } catch (reason) {
          setError(reason.message);
        } finally {
          setPending("");
        }
      }

      async function decide(event, decision) {
        if (!event.isTrusted || !approval?.csrf || pending || card.approval?.state !== "pending") return;
        setPending(decision);
        setError("");
        try {
          await read(await fetch(query("/card/decision", { ...params, decision }), {
            method: "POST", headers: { "x-hpcport-panel": approval.csrf },
          }));
          setCard(await read(await fetch(stateUrl)));
          setShowApproval(false);
        } catch (reason) {
          setError(reason.message);
          try { setCard(await read(await fetch(stateUrl))); } catch { /* keep the displayed state */ }
        } finally {
          setPending("");
        }
      }

      async function readLogs(job = "") {
        setPending("logs");
        setError("");
        try {
          const value = await read(await fetch(query("/card/logs", { ...params, ...(job && { job }) })));
          setLogs({ job, value });
        } catch (reason) {
          setError(reason.message);
        } finally {
          setPending("");
        }
      }

      const label = toolNames[toolName.replace(/^hpcport_/, "")] ?? "HPCPort";
      const jobs = card?.jobs ?? [];
      const ended = jobs.filter(job => !activeStates.has(job.state)).length;
      const subject = card?.kind === "batch" ? `批次 ${card.subject}` :
        card?.kind === "op" ? `操作 #${card.subject}` : card?.kind === "wait" ? `等待 #${card.subject}` : "";
      const title = card?.title || label;
      const related = [subject, card?.project, card?.cluster].filter(Boolean).join(" · ");
      return h("article", { style: panel, "aria-label": title },
        h("div", { style: controls },
          h("strong", {}, title),
          h("span", { role: "status", style: secondary },
            card ? labels[card.status] ?? card.status : isResult ? "" : "处理中")),
        related && h("div", { style: secondary }, related),
        card?.detail && h("div", { style: secondary }, card.detail),
        !card && isResult && resultText(block) && pre(resultText(block)),
        jobs.length > 0 && h("div", { style: { marginTop: 8 } },
          h("progress", { max: jobs.length, value: ended, "aria-label": "已结束的 Slurm 作业" }),
          " ", h("span", {}, `已结束 ${ended} / ${jobs.length}`),
          h("ul", { style: { paddingInlineStart: 18, margin: "8px 0" } }, jobs.map(job =>
            h("li", { key: job.id, style: { marginBottom: 6 } },
              h("span", {}, `${job.script} · ${job.slurm_id ?? `#${job.id}`} · ${labels[job.state] ?? job.state}`),
              job.exit_code && h("span", { style: secondary }, ` · 退出码 ${job.exit_code}`),
              job.slurm_id && " ",
              job.slurm_id && button("查看日志", () => readLogs(String(job.id)), { disabled: Boolean(pending) }))))),
        h("div", { style: controls },
          card?.approval && button(showApproval ? "收起审批" : `查看审批 #${card.approval.id}`,
            review, { disabled: Boolean(pending), "aria-expanded": showApproval }),
          card?.logs && button("查看日志", () => readLogs(), { disabled: Boolean(pending) })),
        showApproval && approval?.approval && h("section", { style: { marginTop: 8 } },
          h("div", {}, card?.approval?.summary ?? approval.approval.summary),
          approvalText(approval.approval) && pre(approvalText(approval.approval)),
          card?.approval?.comment && h("div", { style: secondary }, card.approval.comment),
          card?.approval?.state === "pending" && h("div", { style: controls },
            button("批准此次", event => decide(event, "approve"), { disabled: Boolean(pending) || !approval.csrf }),
            button("拒绝", event => decide(event, "reject"), { disabled: Boolean(pending) || !approval.csrf }))),
        logs && h("section", { style: { marginTop: 8 } },
          h("div", { style: controls },
            h("strong", {}, logs.job ? `作业 #${logs.value.job?.slurm_id ?? logs.job} 日志` : "远程输出"),
            button("刷新日志", () => readLogs(logs.job), { disabled: Boolean(pending) }),
            button("收起日志", () => setLogs(undefined))),
          logs.job && logs.value.stdout && h("div", {}, "标准输出", pre(logs.value.stdout)),
          logs.job && logs.value.stderr && h("div", {}, "标准错误", pre(logs.value.stderr)),
          !logs.job && logs.value.output && pre(logs.value.output),
          !logs.value.stdout && !logs.value.stderr && !logs.value.output && h("p", { style: secondary }, "暂时没有日志。")),
        pending === "logs" && h("div", { role: "status", style: secondary }, "正在读取日志…"),
        error && h("p", { role: "alert" }, error));
    }

    return {
      inject: ["slots", "layout", "uiSession", "uiWorkspace", "workspaces", "sessions"],
      apply(ctx) {
        const subscriptions = new Set();
        let pendingVisit;
        let handledRequest;

        function activeSessionId() {
          return ctx.uiSession.adapter.current.getSnapshot().props?.sessionId;
        }

        function sessionOrigin(sessionId = activeSessionId()) {
          const { byId } = ctx.sessions.list.getSnapshot();
          const session = byId[sessionId];
          const rootSession = session?.parentId ? byId[session.parentId] : session;
          return rootSession?.cwd ? {
            id: rootSession.id ?? sessionId, cwd: rootSession.cwd, title: rootSession.displayTitle || rootSession.title,
          } : undefined;
        }

        function openManagement(tab, sessionId) {
          const visit = { tab: tabs.has(tab) ? tab : undefined, origin: sessionOrigin(sessionId) };
          if (!subscriptions.size) pendingVisit = visit;
          for (const listener of subscriptions) listener(visit);
          ctx.layout.selectPanel(management);
        }

        async function openProjectSession(project) {
          let { items, archivedSessionIds = [] } = ctx.workspaces.list.getSnapshot();
          let workspace = items.find(item => item.path === project.cwd);
          if (!workspace) {
            const result = await ctx.workspaces.create({ path: project.cwd });
            if (!result.ok) throw new Error(result.error?.message || "无法打开该项目目录");
            workspace = result.value.workspace;
          }
          const { byId } = ctx.sessions.list.getSnapshot();
          const selected = activeSessionId();
          const sessions = workspace.sessionIds
            .filter(id => !archivedSessionIds.includes(id) && byId[id] && !byId[id].parentId)
            .sort((a, b) => (byId[b].updatedAt ?? 0) - (byId[a].updatedAt ?? 0));
          if (sessions.includes(selected)) {
            ctx.layout.selectPanel(null);
          } else if (sessions.length) {
            ctx.uiWorkspace.openSession(sessions[0]);
          } else {
            await ctx.uiWorkspace.openWorkspace(workspace.workspaceId);
          }
        }

        ctx.effect(() => {
          let disposed = false;
          let timer;
          const stop = new AbortController();
          async function poll() {
            try {
              const { request } = await read(await fetch(`${root}/navigation`, { signal: stop.signal }));
              if (disposed) return;
              if (request && request.id !== handledRequest && Date.now() - request.createdAt < 5000) {
                if (request.sessionId === activeSessionId()) {
                  openManagement(request.tab, request.sessionId);
                }
              }
              handledRequest = request?.id;
            } catch {
              // The next poll will resume after the Host is available.
            } finally {
              if (!disposed) timer = setTimeout(poll, 1200);
            }
          }
          poll();
          return () => { disposed = true; stop.abort(); clearTimeout(timer); };
        });

        function useSetup() {
          const [state, setState] = React.useState();
          const [pending, setPending] = React.useState(false);
          const [error, setError] = React.useState("");

          async function refresh(signal) {
            setError("");
            try {
              const value = await read(await fetch(`${root}/setup`, { signal }));
              if (!signal?.aborted) setState(value);
            } catch (reason) {
              if (!signal?.aborted) setError(reason.message);
            }
          }

          React.useEffect(() => {
            const stop = new AbortController();
            refresh(stop.signal);
            return () => stop.abort();
          }, []);

          async function initialize(event, choice) {
            if (!event.isTrusted || pending) return;
            setPending(true);
            setError("");
            try {
              setState(await read(await fetch(`${root}/setup`, {
                method: "POST",
                headers: { "content-type": "application/json", "x-hpcport-panel": state.csrf },
                body: JSON.stringify({ choice }),
              })));
            } catch (reason) {
              setError(reason.message);
            } finally {
              setPending(false);
            }
          }

          return { state, error, pending, refresh, initialize };
        }

        function SetupPage({ setup }) {
          const { state, error, pending, refresh, initialize } = setup;
          return h("section", { style: page },
            h("h1", {}, "设置 HPCPort"),
            error && h("p", { role: "alert" }, error),
            !state && !error && h("p", { role: "status" }, "正在准备 HPCPort…"),
            !state && error && button("重试", () => refresh()),
            state && !state.initialized && state.available && h(React.Fragment, {},
              h("p", {}, `发现 ${state.projects} 个现有 HPCPort 项目。可以把项目、服务器配置和历史复制到玻尔的独立数据目录。`),
              h("div", { style: controls },
                button("载入现有数据", event => initialize(event, "import"), { disabled: pending }),
                button("从空工作台开始", event => initialize(event, "new"), { disabled: pending }))));
        }

        function Launcher() {
          const setup = useSetup();
          const current = ctx.uiSession.adapter.current;
          const { props } = React.useSyncExternalStore(current.subscribe, current.getSnapshot);
          const sessions = React.useSyncExternalStore(ctx.sessions.list.subscribe, ctx.sessions.list.getSnapshot);
          const workspaces = React.useSyncExternalStore(ctx.workspaces.list.subscribe, ctx.workspaces.list.getSnapshot);
          const [projects, setProjects] = React.useState();
          const [opening, setOpening] = React.useState("");
          const [error, setError] = React.useState("");
          const active = sessions.byId[props?.sessionId];
          const initialised = Boolean(setup.state?.initialized);
          const activeProject = Boolean(active?.cwd && (
            workspaces.items.some(workspace => workspace.sessionIds.includes(active.id)) ||
            projects?.some(project => project.cwd === active.cwd)
          ));

          React.useEffect(() => {
            if (!initialised || activeProject) return;
            const stop = new AbortController();
            fetch(`${root}/projects`, { signal: stop.signal }).then(read).then(value => {
              if (!stop.signal.aborted) setProjects(value.projects);
            }).catch(reason => {
              if (!stop.signal.aborted) setError(reason.message);
            });
            return () => stop.abort();
          }, [initialised, activeProject]);

          React.useEffect(() => {
            if (!initialised || !activeProject || !active) return;
            if (active.parentId) ctx.uiWorkspace.openSession(active.parentId);
            else ctx.layout.selectPanel(null);
          }, [initialised, activeProject, active?.id, active?.parentId]);

          async function openProject(project) {
            setOpening(project.name);
            setError("");
            try {
              await openProjectSession(project);
            } catch (reason) {
              setError(reason.message);
            } finally {
              setOpening("");
            }
          }

          if (!initialised) return h(SetupPage, { setup });
          return h("section", { style: page },
            h("h1", {}, "HPCPort"),
            error && h("p", { role: "alert" }, error),
            (activeProject || (!projects && !error)) && h("p", { role: "status" }, "正在打开项目会话…"),
            !activeProject && projects?.some(project => project.cwd && project.clusters.length) &&
              h("p", {}, "选择项目，在玻尔会话中发起计算。"),
            !activeProject && projects && h("ul", { style: { listStyle: "none", padding: 0 } },
              projects.filter(project => project.cwd && project.clusters.length).map(project =>
                h("li", { key: project.name, style: panel },
                  button(project.name, () => openProject(project), { disabled: Boolean(opening) }),
                  h("div", { style: secondary }, project.clusters.join(" · "))))),
            !activeProject && projects && !projects.some(project => project.cwd && project.clusters.length) &&
              h("p", {}, "请在管理页绑定项目目录，并添加一台计算服务器。"),
            button("打开管理", () => openManagement("settings")));
        }

        function Management() {
          const setup = useSetup();
          const initialized = Boolean(setup.state?.initialized);
          const [visit, setVisit] = React.useState(() => pendingVisit ?? { origin: sessionOrigin() });
          const [launch, setLaunch] = React.useState();
          const [error, setError] = React.useState("");
          const iframe = React.useRef(null);
          const opening = React.useRef(false);
          const [frame, setFrame] = React.useState({ attempt: 0, broken: false });
          const frameCheck = React.useRef();

          React.useEffect(() => () => clearTimeout(frameCheck.current), []);

          // The bundled service serves the page and its assets. When the styles or the script
          // did not load, for example while the service starts, offer a reload instead.
          function checkFrame(attempt) {
            clearTimeout(frameCheck.current);
            const started = Date.now();
            const check = () => {
              let doc;
              try { doc = iframe.current?.contentDocument; } catch { return; }
              if (!doc?.documentElement) return;
              const stylesheet = doc.querySelector('link[rel="stylesheet"]');
              const styled = Boolean(stylesheet?.sheet);
              // app.js marks the embedded page once its module and translations have loaded.
              const scripted = doc.documentElement.dataset.hpcportEmbedded !== undefined;
              if (styled && scripted) return;
              if (styled && Date.now() - started < 5000) {
                frameCheck.current = setTimeout(check, 250);
                return;
              }
              setFrame(current => current.attempt === attempt ? { attempt, broken: true } : current);
            };
            check();
          }

          React.useEffect(() => {
            pendingVisit = undefined;
            const changeTab = request => setVisit(current => ({ ...current, tab: request.tab }));
            subscriptions.add(changeTab);
            return () => subscriptions.delete(changeTab);
          }, []);

          React.useEffect(() => {
            if (!initialized) return;
            const cwd = visit.origin?.cwd;
            if (!cwd) { setLaunch({}); return; }
            const stop = new AbortController();
            fetch(query("/projects", { cwd }), { signal: stop.signal }).then(read).then(value => {
              if (!stop.signal.aborted) setLaunch({ project: value.project });
            }).catch(reason => {
              if (!stop.signal.aborted) setError(reason.message);
            });
            return () => stop.abort();
          }, [initialized, visit.origin]);

          React.useEffect(() => {
            const stop = new AbortController();
            async function handleMessage(event) {
              if (event.source !== iframe.current?.contentWindow ||
                  event.data?.type !== "hpcport:open-project" || opening.current ||
                  typeof event.data.project !== "string") return;
              opening.current = true;
              setError("");
              try {
                const { projects } = await read(await fetch(`${root}/projects`, { signal: stop.signal }));
                if (stop.signal.aborted) return;
                const project = projects.find(item => item.name === event.data.project && item.cwd && item.clusters.length);
                if (!project) throw new Error("请先绑定项目目录和计算服务器。");
                await openProjectSession(project);
              } catch (reason) {
                if (!stop.signal.aborted) setError(reason.message);
              } finally {
                opening.current = false;
              }
            }
            window.addEventListener("message", handleMessage);
            return () => { stop.abort(); window.removeEventListener("message", handleMessage); };
          }, []);

          function goBack() {
            const id = visit.origin.id;
            if (id === activeSessionId()) ctx.layout.selectPanel(null);
            else if (ctx.sessions.list.getSnapshot().byId[id]) ctx.uiWorkspace.openSession(id);
            else setError("原会话已不可用。可从项目卡片打开项目会话。");
          }

          const returnLabel = visit.origin?.title ? `返回「${visit.origin.title}」会话` : "返回原会话";
          const source = launch?.project ? query("/", { project: launch.project }) : `${root}/`;
          return h("section", { className: "hpcport-management", "aria-label": "HPCPort 管理" },
            h("style", {}, managementStyles),
            h("header", {},
              visit.origin && h("button", {
                type: "button", className: "hpcport-back", title: returnLabel, "aria-label": returnLabel,
                onClick: goBack,
              }),
              h("strong", {}, "HPCPort 管理"),
              visit.origin?.title && h("span", { className: "hpcport-origin", title: visit.origin.title }, visit.origin.title)),
            error && h("p", { role: "alert" }, error),
            !initialized && h(SetupPage, { setup }),
            initialized && !launch && !error && h("p", { role: "status" }, "正在打开管理页…"),
            initialized && launch && frame.broken && h("div", { role: "alert" },
              h("p", {}, "HPCPort 管理页没有完整加载，后台服务可能仍在启动。"),
              button("重新加载", () => setFrame(current => ({ attempt: current.attempt + 1, broken: false })))),
            initialized && launch && !frame.broken && h("iframe", {
              key: frame.attempt,
              ref: iframe,
              title: "HPCPort 工作台",
              src: source + (visit.tab ? `#${visit.tab}` : ""),
              onLoad: () => checkFrame(frame.attempt),
            }));
        }

        // Outline icons on a 24-unit grid that follow the sidebar's text colour.
        const icon = (...children) => () => h("svg", {
          "aria-hidden": true, focusable: "false", width: 20, height: 20, viewBox: "0 0 24 24",
          fill: "none", stroke: "currentColor", strokeWidth: 1.6, strokeLinecap: "round",
          strokeLinejoin: "round", style: { display: "block", flex: "none" },
        }, ...children);
        const indicator = d => h("path", { d, strokeWidth: 2.4 });
        // Two interconnected servers: the compute cluster reached from a conversation.
        const clusterIcon = icon(
          h("rect", { x: 3, y: 4, width: 14, height: 6.5, rx: 1.8 }),
          h("rect", { x: 3, y: 13.5, width: 14, height: 6.5, rx: 1.8 }),
          indicator("M6.5 7.25h.01M6.5 16.75h.01"),
          h("path", { d: "M10 7.25h3.5M10 16.75h3.5" }),
          h("path", { d: "M17 7.25h2a1.5 1.5 0 0 1 1.5 1.5v6.5a1.5 1.5 0 0 1-1.5 1.5h-2" }));
        // One server above two sliders: settings, approvals and jobs.
        const managementIcon = icon(
          h("rect", { x: 3, y: 3.5, width: 18, height: 6.5, rx: 1.8 }),
          indicator("M6.5 6.75h.01"),
          h("path", { d: "M10 6.75h7.5" }),
          h("path", { d: "M3 14.5h8.5M15.5 14.5H21M3 19.5h3.5M10.5 19.5H21" }),
          h("circle", { cx: 13.5, cy: 14.5, r: 2 }),
          h("circle", { cx: 8.5, cy: 19.5, r: 2 }));

        function addPage(id, label, component, renderIcon) {
          ctx.slots.inject("main", () => ctx.slots.register({ name: "main", key: id }, component));
          ctx.slots.inject("sidebar.panellist", () => ctx.slots.register({
            name: "sidebar.panellist", id, label, order: id === launcher ? 60 : 61,
          }, renderIcon));
        }

        addPage(launcher, "HPCPort", Launcher, clusterIcon);
        addPage(management, "HPCPort 管理", Management, managementIcon);

        ctx.slots.inject("conversation.session.header.utilities", () => ctx.slots.register({
          name: "conversation.session.header.utilities", id: "hpcport-manage", order: 90,
        }, ({ sessionId }) => button("HPCPort 管理", () => openManagement(undefined, sessionId))));

        for (const tool of Object.keys(toolNames)) {
          ctx.slots.inject("tool.call.toolview", () => ctx.slots.register({
            name: "tool.call.toolview", key: `hpcport_${tool}`,
          }, JobCard));
        }
        ctx.slots.inject("tool.call.toolview", () => ctx.slots.register({
          name: "tool.call.toolview", key: "hpcport_open_dashboard",
        }, ({ phase, sessionId }) => phase === "result" &&
          button("打开 HPCPort 管理", () => openManagement("approvals", sessionId))));
      },
    };
  },
});
