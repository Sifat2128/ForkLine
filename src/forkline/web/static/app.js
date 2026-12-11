const state = {
  latest: null,
  tasks: [],
  selectedTask: "wait",
  config: {
    heartbeat_interval_seconds: 5,
    stale_heartbeat_seconds: 15,
    recovery_interval_seconds: 10,
    job_timeout_seconds: 10,
    killpg_grace_seconds: 3,
  },
  jobFilter: "ALL",
  showOfflineWorkers: false,
  selectedTerminalPid: "ALL", // "ALL" or numeric PID
  inspectedJobId: null,
};

// ---------- Utilities ----------

function escapeHtml(str) {
  if (str === null || str === undefined) return "";
  return String(str)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function showToast(message, tone = "info") {
  const container = document.getElementById("toast-container");
  const styles = {
    info: "bg-slate-900/95 border-sky-500/40 text-sky-200",
    success: "bg-slate-900/95 border-emerald-500/40 text-emerald-200",
    warn: "bg-slate-900/95 border-amber-500/40 text-amber-200",
    danger: "bg-slate-900/95 border-rose-500/50 text-rose-200",
  };

  const el = document.createElement("div");
  el.className = `pointer-events-auto px-3.5 py-2 rounded-lg border text-xs font-mono shadow-xl transition-all duration-300 ${styles[tone] || styles.info}`;
  el.textContent = message;
  container.appendChild(el);

  setTimeout(() => {
    el.classList.add("opacity-0", "translate-y-1");
    setTimeout(() => el.remove(), 300);
  }, 3000);
}

function showFormError(message) {
  const box = document.getElementById("form-error");
  if (!message) {
    box.classList.add("hidden");
    box.textContent = "";
    return;
  }
  box.textContent = message;
  box.classList.remove("hidden");
}

function showSystemAlert(message) {
  const banner = document.getElementById("system-alert");
  const textEl = document.getElementById("system-alert-text");
  if (!message) {
    banner.classList.add("hidden");
    textEl.textContent = "";
    return;
  }
  textEl.textContent = message;
  banner.classList.remove("hidden");
}

function formatDuration(job, serverTimeIso) {
  if (!job.started_at) return "—";
  const start = new Date(job.started_at).getTime();
  const isTerminal = ["COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"].includes(job.status);
  const endIso = job.finished_at || (isTerminal ? null : serverTimeIso);
  if (!endIso) return "—";
  const end = new Date(endIso).getTime();
  if (Number.isNaN(start) || Number.isNaN(end)) return "—";
  const sec = Math.max(0, (end - start) / 1000);
  return `${sec.toFixed(1)}s`;
}

function formatIsoTime(iso) {
  if (!iso) return "—";
  const dt = new Date(iso);
  if (Number.isNaN(dt.getTime())) return String(iso);
  return dt.toLocaleTimeString([], { hour12: false });
}

function prettyPayload(raw) {
  if (!raw) return "{}";
  try {
    return JSON.stringify(JSON.parse(raw), null, 2);
  } catch {
    return String(raw);
  }
}

function statusBadgeHtml(status) {
  const map = {
    QUEUED: "bg-amber-500/15 text-amber-300 border-amber-500/35",
    RUNNING: "bg-sky-500/15 text-sky-300 border-sky-500/40",
    SUSPENDED: "bg-purple-500/15 text-purple-300 border-purple-500/40",
    COMPLETED: "bg-emerald-500/15 text-emerald-300 border-emerald-500/35",
    TIMED_OUT: "bg-rose-500/15 text-rose-300 border-rose-500/40",
    FAILED: "bg-red-500/15 text-red-300 border-red-500/40",
    CANCELLED: "bg-slate-700/40 text-slate-400 border-slate-600/60",
  };
  const cls = map[status] || "bg-slate-700/40 text-slate-300 border-slate-600";
  const pulse =
    status === "RUNNING"
      ? `<span class="w-1.5 h-1.5 rounded-full bg-sky-400 animate-ping mr-1.5"></span>`
      : "";
  return `<span class="inline-flex items-center px-2 py-0.5 rounded border text-[10px] font-semibold tracking-wide ${cls}">${pulse}${escapeHtml(status)}</span>`;
}

function highlightLogLine(line) {
  const safe = escapeHtml(line);
  if (/Recovered abandoned|requeued|fenced out/i.test(line)) {
    return `<span class="text-amber-300 font-semibold">${safe}</span>`;
  }
  if (/TIMED_OUT|exceeded its time limit|timed out|SIGKILL|code -9|failed|error|traceback/i.test(line)) {
    return `<span class="text-rose-400">${safe}</span>`;
  }
  if (/completed successfully|Worker started|Spawned child process/i.test(line)) {
    return `<span class="text-emerald-400">${safe}</span>`;
  }
  if (/claimed job|Shutdown requested|OFFLINE|Worker stopped/i.test(line)) {
    return `<span class="text-sky-300">${safe}</span>`;
  }
  if (/^\[process exited/.test(line)) {
    return `<span class="text-slate-500 italic">${safe}</span>`;
  }
  return `<span class="text-slate-300">${safe}</span>`;
}

// ---------- API Calls ----------

async function apiRequest(url, method = "GET", body = null) {
  const options = { method, headers: {} };
  if (body !== null) {
    options.headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(body);
  }
  const res = await fetch(url, options);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.detail || `HTTP ${res.status}`);
  }
  return data;
}

async function submitTaskJob(taskName, payload, priority = 0) {
  const data = await apiRequest("/api/jobs", "POST", {
    task_name: taskName,
    priority,
    payload,
  });
  showToast(`Job #${data.id} queued (${taskName}, pri=${priority})`, "info");
  return data;
}

async function pauseJob(jobId) {
  try {
    await apiRequest(`/api/jobs/${jobId}/pause`, "POST");
    showToast(`Job #${jobId} paused (SIGSTOP)`, "warn");
    if (state.inspectedJobId === jobId) await openJobInspector(jobId);
  } catch (err) {
    showToast(`Pause failed: ${err.message}`, "warn");
  }
}

async function resumeJob(jobId) {
  try {
    await apiRequest(`/api/jobs/${jobId}/resume`, "POST");
    showToast(`Job #${jobId} resumed (SIGCONT)`, "info");
    if (state.inspectedJobId === jobId) await openJobInspector(jobId);
  } catch (err) {
    showToast(`Resume failed: ${err.message}`, "warn");
  }
}

async function cancelJob(jobId) {
  try {
    await apiRequest(`/api/jobs/${jobId}/cancel`, "POST");
    showToast(`Job #${jobId} cancelled`, "info");
    if (state.inspectedJobId === jobId) {
      await openJobInspector(jobId);
    }
  } catch (err) {
    showToast(`Cancel failed: ${err.message}`, "warn");
  }
}

async function runManualRecovery() {
  try {
    const data = await apiRequest("/api/recovery/run", "POST");
    if (data.count > 0) {
      showToast(`Recovered ${data.count} job(s): ${data.recovered_job_ids.join(", ")}`, "warn");
    } else {
      showToast("Stale recovery checked: no stuck jobs found", "info");
    }
  } catch (err) {
    showToast(`Recovery failed: ${err.message}`, "danger");
  }
}

async function spawnWorker() {
  try {
    const data = await apiRequest("/api/workers/spawn", "POST");
    showToast(`Spawned worker PID ${data.pid}`, "success");
  } catch (err) {
    showToast(`Spawn failed: ${err.message}`, "danger");
  }
}

async function stopWorker(pid) {
  try {
    const data = await apiRequest(`/api/workers/${pid}/stop`, "POST");
    if (data.already_exited) {
      showToast(data.message || `Worker PID ${pid} already exited`, "info");
    } else {
      showToast(`Sent SIGTERM (graceful) to PID ${pid}`, "warn");
    }
  } catch (err) {
    showToast(`Stop failed: ${err.message}`, "danger");
  }
}

async function killWorker(pid) {
  try {
    const data = await apiRequest(`/api/workers/${pid}/kill`, "POST");
    if (data.already_exited) {
      showToast(data.message || `Worker PID ${pid} already exited`, "info");
    } else {
      showToast(`Sent SIGKILL (-9) to PID ${pid} — watch 15s recovery`, "danger");
    }
  } catch (err) {
    showToast(`Kill failed: ${err.message}`, "danger");
  }
}

async function dismissWorkerPane(pid) {
  try {
    await apiRequest(`/api/workers/${pid}/dismiss`, "POST");
  } catch (err) {
    showToast(`Dismiss failed: ${err.message}`, "danger");
  }
}

async function clearExitedPanes() {
  try {
    const data = await apiRequest("/api/workers/clear-exited", "POST");
    if (data.removed > 0) {
      showToast(`Cleared ${data.removed} exited terminal pane(s)`, "info");
    }
  } catch (err) {
    showToast(`Clear failed: ${err.message}`, "danger");
  }
}

// ---------- Dynamic Task Form ----------

function getSelectedTaskDef() {
  return state.tasks.find((t) => t.name === state.selectedTask) || state.tasks[0] || null;
}

function renderTaskFormOptions(tasks) {
  if (!tasks || tasks.length === 0) return;

  const prevSignature = JSON.stringify(state.tasks);
  const nextSignature = JSON.stringify(tasks);
  if (prevSignature === nextSignature && document.getElementById("dynamic-payload-fields").children.length > 0) {
    return;
  }

  state.tasks = tasks;
  const selectEl = document.getElementById("task-select");
  if (!tasks.some((t) => t.name === state.selectedTask)) {
    state.selectedTask = tasks[0].name;
  }

  selectEl.innerHTML = tasks
    .map(
      (t) =>
        `<option value="${escapeHtml(t.name)}" class="bg-panel text-slate-100" ${
          t.name === state.selectedTask ? "selected" : ""
        }>${escapeHtml(t.name)}</option>`
    )
    .join("");

  renderPayloadFieldsForSelectedTask();
}

function renderPayloadFieldsForSelectedTask() {
  const taskDef = getSelectedTaskDef();
  const container = document.getElementById("dynamic-payload-fields");
  const descEl = document.getElementById("task-description");

  if (!taskDef) {
    container.innerHTML = "";
    descEl.textContent = "";
    return;
  }

  descEl.textContent = taskDef.description || "";
  showFormError("");

  container.innerHTML = taskDef.fields
    .map((field) => {
      const id = `payload-field-${escapeHtml(field.name)}`;
      const isNum = field.type === "number" || field.type === "integer";
      const val =
        field.default !== null && field.default !== undefined
          ? field.default
          : field.suggested_default ?? "";

      if (field.type === "boolean") {
        return `
          <label class="flex items-center gap-2 rounded-lg bg-obsidian border border-borderline px-2.5 py-1.5 text-xs font-mono text-slate-300 cursor-pointer">
            <input id="${id}" data-field="${escapeHtml(field.name)}" data-type="boolean" type="checkbox" ${val ? "checked" : ""} class="accent-sky-500 cursor-pointer" />
            <span>${escapeHtml(field.name)}</span>
          </label>`;
      }

      if (Array.isArray(field.enum) && field.enum.length > 0) {
        return `
          <div class="flex items-center rounded-lg bg-obsidian border border-borderline px-2.5 py-1 text-xs font-mono focus-within:border-sky-500/70 transition">
            <label for="${id}" class="text-slate-500 mr-2">${escapeHtml(field.name)}:</label>
            <select id="${id}" data-field="${escapeHtml(field.name)}" data-type="${escapeHtml(field.type)}" class="bg-transparent text-slate-100 focus:outline-none">
              ${field.enum
                .map(
                  (opt) =>
                    `<option value="${escapeHtml(opt)}" class="bg-panel" ${
                      opt === val ? "selected" : ""
                    }>${escapeHtml(opt)}</option>`
                )
                .join("")}
            </select>
          </div>`;
      }

      const constraints = [];
      if (field.gt !== null && field.gt !== undefined) constraints.push(`>${field.gt}`);
      if (field.ge !== null && field.ge !== undefined) constraints.push(`>=${field.ge}`);
      if (field.lt !== null && field.lt !== undefined) constraints.push(`<${field.lt}`);
      if (field.le !== null && field.le !== undefined) constraints.push(`<=${field.le}`);
      const hint = constraints.length > 0 ? ` (${constraints.join(", ")})` : "";

      const stepAttr = field.type === "integer" ? 'step="1"' : 'step="any"';
      return `
        <div class="flex items-center rounded-lg bg-obsidian border border-borderline px-2.5 py-1 text-xs font-mono focus-within:border-sky-500/70 transition">
          <label for="${id}" class="text-slate-500 mr-2">${escapeHtml(field.name)}<span class="text-slate-600">${escapeHtml(hint)}</span>:</label>
          <input
            id="${id}"
            data-field="${escapeHtml(field.name)}"
            data-type="${escapeHtml(field.type)}"
            type="${isNum ? "number" : "text"}"
            ${isNum ? stepAttr : ""}
            value="${escapeHtml(val)}"
            class="w-20 bg-transparent text-slate-100 focus:outline-none"
          />
        </div>`;
    })
    .join("");
}

function collectPayloadFromForm() {
  const inputs = document.querySelectorAll("#dynamic-payload-fields [data-field]");
  const payload = {};
  for (const el of inputs) {
    const fieldName = el.dataset.field;
    const fieldType = el.dataset.type;
    if (fieldType === "boolean") {
      payload[fieldName] = Boolean(el.checked);
    } else if (fieldType === "integer") {
      const raw = el.value.trim();
      if (raw === "") {
        payload[fieldName] = null;
      } else {
        const parsed = Number(raw);
        payload[fieldName] = Number.isNaN(parsed) ? raw : parsed;
      }
    } else if (fieldType === "number") {
      const raw = el.value.trim();
      if (raw === "") {
        payload[fieldName] = null;
      } else {
        const parsed = Number(raw);
        payload[fieldName] = Number.isNaN(parsed) ? raw : parsed;
      }
    } else {
      payload[fieldName] = el.value;
    }
  }
  return payload;
}

// ---------- Renderers ----------

function renderConfigAndKpis(data) {
  if (data.config) {
    state.config = data.config;
    document.getElementById("cfg-hb").textContent = `${data.config.heartbeat_interval_seconds}s`;
    document.getElementById("cfg-stale").textContent = `${data.config.stale_heartbeat_seconds}s`;
    document.getElementById("cfg-timeout").textContent = `${data.config.job_timeout_seconds}s`;
    document.getElementById("cfg-grace").textContent = `${data.config.killpg_grace_seconds}s`;
  }

  const activeWorkers = data.workers.filter((w) => w.status === "ACTIVE").length;
  const counts = data.job_counts || {
    QUEUED: 0,
    RUNNING: 0,
    COMPLETED: 0,
    TIMED_OUT: 0,
    FAILED: 0,
    CANCELLED: 0,
  };

  document.getElementById("kpi-workers").textContent = activeWorkers;
  document.getElementById("kpi-queued").textContent = counts.QUEUED ?? 0;
  document.getElementById("kpi-running").textContent = counts.RUNNING ?? 0;
  document.getElementById("kpi-completed").textContent = counts.COMPLETED ?? 0;
  document.getElementById("kpi-timeout").textContent = counts.TIMED_OUT ?? 0;
  document.getElementById("kpi-failed").textContent = counts.FAILED ?? 0;
  document.getElementById("kpi-cancelled").textContent = counts.CANCELLED ?? 0;

  document.getElementById("server-clock").textContent = formatIsoTime(data.server_time);
}

function workerHealthBadge(w) {
  switch (w.health_state) {
    case "ACTIVE":
      return `<span class="inline-flex items-center gap-1.5 text-[10px] font-mono font-semibold text-emerald-300">
        <span class="w-2 h-2 rounded-full bg-emerald-400 animate-pulse"></span>ACTIVE
      </span>`;
    case "STOPPING":
      return `<span class="inline-flex items-center gap-1.5 text-[10px] font-mono font-semibold text-amber-300">
        <span class="w-2 h-2 rounded-full bg-amber-400 animate-pulse"></span>STOPPING (SIGTERM)
      </span>`;
    case "STALE":
      return `<span class="inline-flex items-center gap-1.5 text-[10px] font-mono font-semibold text-rose-400">
        <span class="w-2 h-2 rounded-full bg-rose-500 animate-ping"></span>STALE (&gt;15s)
      </span>`;
    case "DEAD_AWAITING_RECOVERY":
      return `<span class="inline-flex items-center gap-1.5 text-[10px] font-mono font-semibold text-rose-400">
        <span class="w-2 h-2 rounded-full bg-rose-500 animate-ping"></span>DEAD · AWAITING RECOVERY
      </span>`;
    case "CRASHED":
      return `<span class="text-[10px] font-mono font-semibold text-rose-400">CRASHED (${w.exit_code})</span>`;
    default:
      return `<span class="text-[10px] font-mono text-slate-500">OFFLINE</span>`;
  }
}

function renderWorkers(data) {
  const container = document.getElementById("workers-container");
  const staleTtl = state.config.stale_heartbeat_seconds || 15;

  const runningJobByWorker = new Map();
  for (const job of data.jobs) {
    if (job.status === "RUNNING" && job.worker_id) {
      runningJobByWorker.set(job.worker_id, job);
    }
  }

  const totalCount = data.workers.length;
  const visibleWorkers = state.showOfflineWorkers
    ? data.workers
    : data.workers.filter((w) => w.status === "ACTIVE");

  document.getElementById("worker-count-pill").textContent =
    `${visibleWorkers.length} shown / ${totalCount} total`;

  if (visibleWorkers.length === 0) {
    container.innerHTML = `
      <div class="text-center py-10 text-xs font-mono text-slate-500">
        No ${state.showOfflineWorkers ? "" : "ACTIVE "}workers found.
        <div class="mt-1 text-slate-600">Click <span class="text-emerald-400">Spawn Worker</span> or run <span class="text-slate-300">python -m forkline.worker</span>.</div>
      </div>`;
    return;
  }

  // Remove empty placeholder if present
  if (!container.querySelector("[data-worker-id]")) {
    container.innerHTML = "";
  }

  const visibleIds = new Set(visibleWorkers.map((w) => w.id));
  for (const existing of Array.from(container.querySelectorAll("[data-worker-id]"))) {
    if (!visibleIds.has(existing.dataset.workerId)) {
      existing.remove();
    }
  }

  visibleWorkers.forEach((w, idx) => {
    const isActive = w.status === "ACTIVE";
    const currentJob = runningJobByWorker.get(w.id);
    const elapsed = w.seconds_since_heartbeat ?? 0;
    const pct = Math.min(100, Math.round((elapsed / staleTtl) * 100));

    let barColor = "bg-emerald-500";
    let hbTextColor = "text-emerald-400";
    if (!isActive) {
      barColor = "bg-slate-600";
      hbTextColor = "text-slate-500";
    } else if (w.health_state === "DEAD_AWAITING_RECOVERY" || elapsed >= 11) {
      barColor = "bg-rose-500";
      hbTextColor = "text-rose-400 font-semibold";
    } else if (elapsed >= 6 || w.stopping) {
      barColor = "bg-amber-400";
      hbTextColor = "text-amber-300";
    }

    const canSignal = isActive && w.pid !== null && w.os_alive !== false;
    const structureKey = `${w.id}|${w.is_managed}|${w.health_state}|${canSignal}|${currentJob ? currentJob.id : "idle"}`;

    let card = container.querySelector(`[data-worker-id="${CSS.escape(w.id)}"]`);
    if (!card || card.dataset.structureKey !== structureKey) {
      const sourceBadge = w.is_managed
        ? `<span class="text-[9px] font-mono px-1.5 py-0.5 rounded bg-sky-500/15 text-sky-300 border border-sky-500/30">UI-MANAGED</span>`
        : `<span class="text-[9px] font-mono px-1.5 py-0.5 rounded bg-purple-500/15 text-purple-300 border border-purple-500/30">EXTERNAL CLI</span>`;

      let jobLine;
      if (currentJob) {
        const childNote =
          currentJob.spawned_child_pids && currentJob.spawned_child_pids.length > 0
            ? `<span class="text-[10px] text-amber-300 ml-1">· child PID ${currentJob.spawned_child_pids.join(", ")}</span>`
            : "";
        jobLine = `<div class="mt-2.5 px-2.5 py-1.5 rounded-md bg-sky-500/10 border border-sky-500/25 flex items-center justify-between gap-2 text-[11px] font-mono">
          <span class="text-sky-300 truncate">Job #${currentJob.id} (${escapeHtml(currentJob.task_name)})${childNote}</span>
          <span class="text-slate-400 shrink-0">${escapeHtml(currentJob.payload)}</span>
        </div>`;
      } else if (w.health_state === "DEAD_AWAITING_RECOVERY") {
        jobLine = `<div class="mt-2.5 px-2.5 py-1.5 rounded-md bg-rose-500/10 border border-rose-500/25 text-[11px] font-mono text-rose-300">
          Process terminated abruptly (no OFFLINE write) — recovery after ${staleTtl}s TTL
        </div>`;
      } else if (w.stopping) {
        jobLine = `<div class="mt-2.5 px-2.5 py-1.5 rounded-md bg-amber-500/10 border border-amber-500/25 text-[11px] font-mono text-amber-300">
          SIGTERM received — exiting &amp; marking OFFLINE
        </div>`;
      } else {
        jobLine = `<div class="mt-2.5 px-2.5 py-1.5 rounded-md bg-obsidian/70 border border-borderline/70 text-[11px] font-mono text-slate-500">
          ${isActive ? "Idle — polling PostgreSQL queue..." : "Disconnected"}
        </div>`;
      }

      const controls = canSignal
        ? `<div class="mt-3 flex items-center gap-2">
            <button data-action="stop" data-pid="${w.pid}" type="button"
              class="worker-action-btn flex-1 py-1.5 rounded-md bg-amber-500/10 hover:bg-amber-500/20 text-amber-300 border border-amber-500/35 text-[11px] font-mono transition cursor-pointer">
              Graceful (SIGTERM)
            </button>
            <button data-action="kill" data-pid="${w.pid}" type="button"
              class="worker-action-btn flex-1 py-1.5 rounded-md bg-rose-500/15 hover:bg-rose-500/30 text-rose-300 border border-rose-500/45 text-[11px] font-mono font-semibold transition cursor-pointer">
              Hard Kill (SIGKILL -9)
            </button>
          </div>`
        : "";

      const wrapper = document.createElement("div");
      wrapper.dataset.workerId = w.id;
      wrapper.dataset.structureKey = structureKey;
      wrapper.className = `rounded-lg p-3.5 bg-panel/80 border ${
        w.health_state === "DEAD_AWAITING_RECOVERY" || w.health_state === "STALE"
          ? "border-rose-500/45"
          : isActive
            ? "border-borderline"
            : "border-borderline/40 opacity-70"
      }`;

      wrapper.innerHTML = `
        <div class="flex items-start justify-between gap-2">
          <div>
            <div class="flex items-center gap-2 flex-wrap">
              <span class="font-mono text-xs font-semibold text-slate-100">${escapeHtml(w.id)}</span>
              ${sourceBadge}
            </div>
            <div class="text-[11px] font-mono text-slate-500 mt-0.5">
              PID ${w.pid ?? "—"} · DB: ${escapeHtml(w.status)}
            </div>
          </div>
          ${workerHealthBadge(w)}
        </div>

        <div class="mt-3">
          <div class="flex items-center justify-between text-[10px] font-mono mb-1">
            <span class="text-slate-400">HEARTBEAT AGE (${staleTtl}s RECOVERY TTL)</span>
            <span data-role="hb-text" class="${hbTextColor}">${elapsed.toFixed(1)}s / ${staleTtl}s</span>
          </div>
          <div class="w-full h-1.5 rounded-full bg-obsidian overflow-hidden border border-borderline/60">
            <div data-role="hb-bar" class="h-full ${barColor} transition-all duration-300" style="width: ${isActive ? pct : 100}%"></div>
          </div>
        </div>

        ${jobLine}
        ${controls}
      `;

      if (card) {
        card.replaceWith(wrapper);
      } else {
        const refNode = container.children[idx] || null;
        container.insertBefore(wrapper, refNode);
      }
      card = wrapper;
    } else {
      // Update only heartbeat age & bar in place so buttons stay stable for clicks
      const hbTextEl = card.querySelector('[data-role="hb-text"]');
      const hbBarEl = card.querySelector('[data-role="hb-bar"]');
      if (hbTextEl) {
        hbTextEl.className = hbTextColor;
        hbTextEl.textContent = `${elapsed.toFixed(1)}s / ${staleTtl}s`;
      }
      if (hbBarEl) {
        hbBarEl.className = `h-full ${barColor} transition-all duration-300`;
        hbBarEl.style.width = `${isActive ? pct : 100}%`;
      }
    }
  });
}

function renderJobs(data) {
  const tbody = document.getElementById("jobs-tbody");
  const filtered =
    state.jobFilter === "ALL"
      ? data.jobs
      : data.jobs.filter((j) => j.status === state.jobFilter);

  if (filtered.length === 0) {
    tbody.innerHTML = `
      <tr>
        <td colspan="7" class="py-10 text-center text-slate-500">
          No jobs match filter <span class="text-slate-300">${escapeHtml(state.jobFilter)}</span>.
        </td>
      </tr>`;
    return;
  }

  tbody.innerHTML = filtered
    .map((job) => {
      const recoveredPill = job.recovered
        ? `<span title="Recovered from offline worker ${escapeHtml(job.recovered_from_worker || "")}" class="ml-1.5 text-[9px] px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/35">RECOVERED${job.recovery_count > 1 ? ` ×${job.recovery_count}` : ""}</span>`
        : "";
      const metaSub = `<div class="text-[9px] text-slate-500 mt-0.5">ep=${job.epoch ?? 0} · pri=${job.status === "QUEUED" ? `${job.effective_priority} (${job.priority})` : job.priority}${job.pgid ? ` · pgid=${job.pgid}` : ""}</div>`;

      let statusNote = "";
      if (job.status === "TIMED_OUT" || job.timed_out_killpg) {
        statusNote = `<div class="text-[9px] text-rose-400/80 mt-0.5">os.killpg${job.exit_signal ? ` (${escapeHtml(job.exit_signal)})` : ""}</div>`;
      } else if (job.status === "FAILED" && (job.exit_code !== null && job.exit_code !== undefined || job.exit_signal)) {
        statusNote = `<div class="text-[9px] text-red-400/80 mt-0.5">exit ${job.exit_code ?? "?"}${job.exit_signal ? ` (${escapeHtml(job.exit_signal)})` : ""}</div>`;
      } else if (job.context_switches > 1 || job.preemptions > 0) {
        statusNote = `<div class="text-[9px] text-slate-400/80 mt-0.5">cs=${job.context_switches} · pre=${job.preemptions}</div>`;
      }

      const cancelBtn =
        job.status === "QUEUED"
          ? `<button type="button" data-action="cancel-job" data-job-id="${job.id}" class="px-2 py-0.5 rounded bg-slate-800 hover:bg-rose-500/20 text-slate-300 hover:text-rose-300 border border-borderline hover:border-rose-500/40 text-[10px] transition cursor-pointer">Cancel</button>`
          : "";
      const pauseBtn =
        job.status === "RUNNING" && job.pgid
          ? `<button type="button" data-action="pause-job" data-job-id="${job.id}" class="px-2 py-0.5 rounded bg-purple-500/15 hover:bg-purple-500/25 text-purple-300 border border-purple-500/35 text-[10px] transition cursor-pointer">Pause</button>`
          : "";
      const resumeBtn =
        job.status === "SUSPENDED" && job.pgid
          ? `<button type="button" data-action="resume-job" data-job-id="${job.id}" class="px-2 py-0.5 rounded bg-sky-500/15 hover:bg-sky-500/25 text-sky-300 border border-sky-500/35 text-[10px] transition cursor-pointer">Resume</button>`
          : "";

      return `
        <tr data-job-row="${job.id}" class="hover:bg-slate-800/35 transition cursor-pointer">
          <td class="py-2.5 px-3.5 text-slate-200 font-semibold whitespace-nowrap">#${job.id}${recoveredPill}${metaSub}</td>
          <td class="py-2.5 px-3 text-sky-300 whitespace-nowrap">${escapeHtml(job.task_name)}</td>
          <td class="py-2.5 px-3 text-slate-400 max-w-[170px] truncate" title="${escapeHtml(job.payload)}">${escapeHtml(job.payload)}</td>
          <td class="py-2.5 px-3 whitespace-nowrap">${statusBadgeHtml(job.status)}${statusNote}</td>
          <td class="py-2.5 px-3 text-slate-400 max-w-[160px] truncate">${job.worker_id ? escapeHtml(job.worker_id) : '<span class="text-slate-600">unassigned</span>'}</td>
          <td class="py-2.5 px-3 text-right text-slate-300 whitespace-nowrap">${formatDuration(job, data.server_time)}</td>
          <td class="py-2.5 px-3 text-right whitespace-nowrap space-x-1">
            ${pauseBtn}${resumeBtn}${cancelBtn}
            <button type="button" data-action="inspect-job" data-job-id="${job.id}" class="px-2 py-0.5 rounded bg-obsidian hover:bg-slate-800 text-slate-400 hover:text-slate-200 border border-borderline text-[10px] transition cursor-pointer">Inspect</button>
          </td>
        </tr>`;
    })
    .join("");
}

function renderEvents(data) {
  const listEl = document.getElementById("events-list");
  const countEl = document.getElementById("event-count-pill");
  const events = data.events || [];
  countEl.textContent = `${events.length} event${events.length === 1 ? "" : "s"}`;

  if (events.length === 0) {
    listEl.innerHTML = `<div class="text-slate-500 italic py-8 text-center">Listening for job &amp; worker transitions...</div>`;
    return;
  }

  const levelColor = {
    info: "text-sky-300 border-sky-500/30 bg-sky-500/5",
    success: "text-emerald-300 border-emerald-500/30 bg-emerald-500/5",
    warn: "text-amber-300 border-amber-500/30 bg-amber-500/5",
    danger: "text-rose-300 border-rose-500/30 bg-rose-500/5",
    muted: "text-slate-400 border-slate-700 bg-slate-800/30",
    race_demo: "text-sky-200 border-sky-400/40 bg-sky-500/10",
    fenced: "text-amber-200 border-amber-400/45 bg-amber-500/10",
    conflict: "text-purple-200 border-purple-400/45 bg-purple-500/10",
    reaped: "text-emerald-200 border-emerald-400/45 bg-emerald-500/10",
  };

  const kindTag = {
    race_demo: "RACE",
    fenced: "FENCED",
    conflict: "CONFLICT",
    reaped: "REAPED",
  };

  listEl.innerHTML = events
    .map((ev) => {
      const cls = levelColor[ev.level] || levelColor.muted;
      const tag = kindTag[ev.kind]
        ? `<span class="text-[9px] px-1.5 py-0.5 rounded bg-obsidian/80 border border-current/30 font-semibold mr-1.5">${kindTag[ev.kind]}</span>`
        : "";
      return `
        <div class="px-2.5 py-1.5 rounded border ${cls} flex items-start justify-between gap-2">
          <span class="leading-snug">${tag}${escapeHtml(ev.message)}</span>
          <span class="text-[10px] text-slate-500 shrink-0">${formatIsoTime(ev.timestamp)}</span>
        </div>`;
    })
    .join("");
}

function renderTerminals(data) {
  const processes = data.managed_processes || [];
  const tabsEl = document.getElementById("terminal-tabs");
  const gridEl = document.getElementById("terminals-grid");
  const clearBtn = document.getElementById("btn-clear-exited");

  const hasExited = processes.some((p) => !p.alive);
  clearBtn.classList.toggle("hidden", !hasExited);

  if (
    state.selectedTerminalPid !== "ALL" &&
    !processes.some((p) => p.pid === state.selectedTerminalPid)
  ) {
    state.selectedTerminalPid = "ALL";
  }

  if (processes.length === 0) {
    tabsEl.innerHTML = "";
    gridEl.innerHTML = `
      <div class="col-span-full flex flex-col items-center justify-center py-10 text-xs font-mono text-slate-500">
        <p>No UI-managed worker processes spawned yet.</p>
        <p class="mt-1 text-slate-600">Click <span class="text-emerald-400">Spawn Worker</span> above to stream real-time worker stdout here.</p>
      </div>`;
    return;
  }

  const tabButtons = [
    `<button data-pid="ALL" class="term-tab px-2.5 py-1 rounded border cursor-pointer ${
      state.selectedTerminalPid === "ALL"
        ? "bg-slate-700 text-slate-100 border-slate-500"
        : "bg-obsidian text-slate-400 border-borderline hover:bg-slate-800"
    }">Split All (${processes.length})</button>`,
    ...processes.map((p) => {
      const active = state.selectedTerminalPid === p.pid;
      const dot = !p.alive
        ? "bg-rose-500"
        : p.stopping
          ? "bg-amber-400"
          : "bg-emerald-400";
      return `<button data-pid="${p.pid}" class="term-tab inline-flex items-center gap-1.5 px-2.5 py-1 rounded border cursor-pointer ${
        active
          ? "bg-slate-700 text-slate-100 border-slate-500"
          : "bg-obsidian text-slate-400 border-borderline hover:bg-slate-800"
      }"><span class="w-1.5 h-1.5 rounded-full ${dot}"></span>PID ${p.pid}</button>`;
    }),
  ];
  tabsEl.innerHTML = tabButtons.join("");

  const visible =
    state.selectedTerminalPid === "ALL"
      ? processes
      : processes.filter((p) => p.pid === state.selectedTerminalPid);
  const singlePane = visible.length === 1;

  // Remove empty placeholder if present
  if (!gridEl.querySelector("[data-term-pid]")) {
    gridEl.innerHTML = "";
  }

  const visiblePids = new Set(visible.map((p) => String(p.pid)));
  for (const existing of Array.from(gridEl.querySelectorAll("[data-term-pid]"))) {
    if (!visiblePids.has(existing.dataset.termPid)) {
      existing.remove();
    }
  }

  visible.forEach((p, idx) => {
    let badge;
    if (p.alive && p.stopping) {
      badge = `<span class="text-[10px] px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/30">STOPPING (SIGTERM)</span>`;
    } else if (p.alive) {
      badge = `<span class="text-[10px] px-1.5 py-0.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/30">RUNNING</span>`;
    } else if (p.exit_code === -9) {
      badge = `<span class="text-[10px] px-1.5 py-0.5 rounded bg-rose-500/15 text-rose-300 border border-rose-500/30">KILLED (SIGKILL -9)</span>`;
    } else {
      badge = `<span class="text-[10px] px-1.5 py-0.5 rounded bg-slate-700/40 text-slate-300 border border-slate-600/60">EXITED (${p.exit_code})</span>`;
    }

    const quickActions = p.alive
      ? `<div class="flex items-center gap-1.5">
           <button data-action="stop" data-pid="${p.pid}" type="button" class="term-action-btn px-2 py-0.5 rounded bg-amber-500/15 hover:bg-amber-500/25 text-amber-300 border border-amber-500/30 text-[10px] cursor-pointer">SIGTERM</button>
           <button data-action="kill" data-pid="${p.pid}" type="button" class="term-action-btn px-2 py-0.5 rounded bg-rose-500/15 hover:bg-rose-500/30 text-rose-300 border border-rose-500/40 text-[10px] cursor-pointer">KILL -9</button>
         </div>`
      : `<button data-action="dismiss" data-pid="${p.pid}" type="button" class="term-action-btn px-2 py-0.5 rounded bg-obsidian hover:bg-slate-800 text-slate-400 border border-borderline text-[10px] cursor-pointer">Dismiss</button>`;

    const headerKey = `${p.alive}|${p.stopping}|${p.exit_code}|${singlePane}`;
    let pane = gridEl.querySelector(`[data-term-pid="${p.pid}"]`);

    if (!pane) {
      pane = document.createElement("div");
      pane.dataset.termPid = String(p.pid);
      pane.dataset.headerKey = headerKey;
      pane.className = `${singlePane ? "col-span-full" : ""} rounded-lg border border-borderline bg-[#080b11] flex flex-col overflow-hidden`;
      pane.innerHTML = `
        <div data-role="term-header" class="px-3 py-2 border-b border-borderline/80 bg-panel/80 flex items-center justify-between gap-2 font-mono text-xs">
          <div class="flex items-center gap-2">
            <span class="text-slate-200 font-semibold">worker :: PID ${p.pid}</span>
            <span data-role="term-badge">${badge}</span>
          </div>
          <div data-role="term-actions">${quickActions}</div>
        </div>
        <div id="term-log-${p.pid}" class="p-3 font-mono text-[11px] h-60 overflow-y-auto space-y-0.5 whitespace-pre-wrap break-words"></div>
      `;
      const refNode = gridEl.children[idx] || null;
      gridEl.insertBefore(pane, refNode);
    } else if (pane.dataset.headerKey !== headerKey) {
      pane.dataset.headerKey = headerKey;
      pane.className = `${singlePane ? "col-span-full" : ""} rounded-lg border border-borderline bg-[#080b11] flex flex-col overflow-hidden`;
      const badgeHost = pane.querySelector('[data-role="term-badge"]');
      const actionsHost = pane.querySelector('[data-role="term-actions"]');
      if (badgeHost) badgeHost.innerHTML = badge;
      if (actionsHost) actionsHost.innerHTML = quickActions;
    }

    const logEl = document.getElementById(`term-log-${p.pid}`);
    if (!logEl) return;

    const atBottom = logEl.scrollHeight - logEl.scrollTop - logEl.clientHeight < 28;
    const prevTop = logEl.scrollTop;
    const renderedCount = Number(logEl.dataset.lineCount || "0");

    if (p.logs.length === 0 && renderedCount === 0) {
      if (!logEl.dataset.waitingShown) {
        logEl.dataset.waitingShown = "1";
        logEl.innerHTML = `<div class="text-slate-600 italic">Waiting for stdout...</div>`;
      }
    } else if (p.logs.length < renderedCount) {
      // Ring buffer rotated past maxlen or reset
      delete logEl.dataset.waitingShown;
      logEl.innerHTML = p.logs.map((line) => `<div class="leading-relaxed">${highlightLogLine(line)}</div>`).join("");
      logEl.dataset.lineCount = String(p.logs.length);
    } else if (p.logs.length > renderedCount) {
      if (logEl.dataset.waitingShown) {
        delete logEl.dataset.waitingShown;
        logEl.innerHTML = "";
      }
      const frag = document.createDocumentFragment();
      for (let i = renderedCount; i < p.logs.length; i++) {
        const div = document.createElement("div");
        div.className = "leading-relaxed";
        div.innerHTML = highlightLogLine(p.logs[i]);
        frag.appendChild(div);
      }
      logEl.appendChild(frag);
      logEl.dataset.lineCount = String(p.logs.length);
    }

    if (atBottom || renderedCount === 0) {
      logEl.scrollTop = logEl.scrollHeight;
    } else {
      logEl.scrollTop = prevTop;
    }
  });
}

// ---------- Job Inspector Modal ----------

function closeJobInspector() {
  state.inspectedJobId = null;
  document.getElementById("job-modal").classList.add("hidden");
}

async function openJobInspector(jobId) {
  state.inspectedJobId = jobId;
  const modal = document.getElementById("job-modal");
  const titleEl = document.getElementById("modal-job-title");
  const bodyEl = document.getElementById("modal-job-body");

  titleEl.textContent = `#${jobId}`;
  bodyEl.innerHTML = `<div class="text-slate-400 py-4">Loading job #${jobId}...</div>`;
  modal.classList.remove("hidden");

  try {
    const job = await apiRequest(`/api/jobs/${jobId}`);
    if (state.inspectedJobId !== jobId) return;

    const recoveryBlock = job.recovered
      ? `<div class="rounded-lg border border-amber-500/35 bg-amber-500/10 p-3 text-amber-200">
           <div class="font-semibold">Recovered &amp; Requeued (${job.recovery_count}×)</div>
           <div class="text-[11px] text-amber-300/90 mt-1">
             Previous owner: ${escapeHtml(job.recovered_from_worker || "offline worker")}
             ${job.recovered_at ? `· Recovered at ${escapeHtml(job.recovered_at)}` : ""}
           </div>
         </div>`
      : "";

    const failureBlock =
      job.failure_reason || job.exit_code !== null
        ? `<div class="rounded-lg border border-rose-500/35 bg-rose-500/10 p-3 text-rose-200">
             <div class="font-semibold">Execution Error</div>
             <div class="text-[11px] mt-1">${escapeHtml(job.failure_reason || `Exit code ${job.exit_code}`)}</div>
           </div>`
        : "";

    const timeoutBlock = job.timed_out_killpg
      ? `<div class="rounded-lg border border-rose-500/35 bg-rose-500/10 p-3 text-rose-200">
           <div class="font-semibold">Process-Group Timeout Escalation</div>
           <div class="text-[11px] mt-1">Exceeded ${state.config.job_timeout_seconds}s worker limit → SIGTERM → ${state.config.killpg_grace_seconds}s grace → SIGKILL via os.killpg</div>
         </div>`
      : "";

    const childBlock =
      job.spawned_child_pids && job.spawned_child_pids.length > 0
        ? `<div><span class="text-slate-500">Spawned Child PIDs:</span> <span class="text-slate-200">${escapeHtml(job.spawned_child_pids.join(", "))}</span></div>`
        : "";

    const cancelFooter =
      job.status === "QUEUED"
        ? `<div class="pt-2 flex justify-end">
             <button id="modal-cancel-job" data-job-id="${job.id}" type="button" class="px-3 py-1.5 rounded-lg bg-rose-500/15 hover:bg-rose-500/25 text-rose-300 border border-rose-500/40 cursor-pointer">
               Cancel Queued Job
             </button>
           </div>`
        : "";

    bodyEl.innerHTML = `
      <div class="flex items-center justify-between gap-3">
        <div class="text-sky-300 font-semibold">${escapeHtml(job.task_name)}</div>
        ${statusBadgeHtml(job.status)}
      </div>

      ${recoveryBlock}
      ${timeoutBlock}
      ${failureBlock}

      <div class="grid grid-cols-2 gap-2.5 rounded-lg bg-obsidian border border-borderline p-3 text-[11px]">
        <div><span class="text-slate-500">ID:</span> <span class="text-slate-200">#${job.id}</span></div>
        <div><span class="text-slate-500">Priority:</span> <span class="text-slate-200">${job.priority}${job.effective_priority !== undefined ? ` (eff ${job.effective_priority})` : ""}</span></div>
        <div><span class="text-slate-500">Epoch:</span> <span class="text-slate-200">${job.epoch ?? 0}</span></div>
        <div><span class="text-slate-500">PGID:</span> <span class="text-slate-200">${job.pgid ?? "—"}</span></div>
        <div><span class="text-slate-500">Context Switches:</span> <span class="text-slate-200">${job.context_switches ?? 0}</span></div>
        <div><span class="text-slate-500">Preemptions:</span> <span class="text-slate-200">${job.preemptions ?? 0}</span></div>
        <div><span class="text-slate-500">Queue Wait:</span> <span class="text-slate-200">${job.queue_wait_seconds !== null && job.queue_wait_seconds !== undefined ? `${job.queue_wait_seconds}s` : "—"}</span></div>
        <div><span class="text-slate-500">Run Time:</span> <span class="text-slate-200">${job.run_time_seconds !== null && job.run_time_seconds !== undefined ? `${job.run_time_seconds}s` : "—"}</span></div>
        <div><span class="text-slate-500">Turnaround:</span> <span class="text-slate-200">${job.turnaround_seconds !== null && job.turnaround_seconds !== undefined ? `${job.turnaround_seconds}s` : "—"}</span></div>
        <div><span class="text-slate-500">Exit Code / Sig:</span> <span class="text-slate-200">${job.exit_code ?? "—"} / ${escapeHtml(job.exit_signal || "—")}</span></div>
        <div class="col-span-2"><span class="text-slate-500">Worker ID:</span> <span class="text-slate-200">${escapeHtml(job.worker_id || "unassigned")}</span></div>
        <div class="col-span-2"><span class="text-slate-500">Created At:</span> <span class="text-slate-300">${escapeHtml(job.created_at || "—")}</span></div>
        <div class="col-span-2"><span class="text-slate-500">Started At:</span> <span class="text-slate-300">${escapeHtml(job.started_at || "—")}</span></div>
        <div class="col-span-2"><span class="text-slate-500">Suspended At:</span> <span class="text-slate-300">${escapeHtml(job.suspended_at || "—")}</span></div>
        <div class="col-span-2"><span class="text-slate-500">Finished At:</span> <span class="text-slate-300">${escapeHtml(job.finished_at || "—")}</span></div>
        ${childBlock}
      </div>

      <div>
        <div class="text-[11px] text-slate-400 mb-1">Payload JSON</div>
        <pre class="rounded-lg bg-obsidian border border-borderline p-3 text-[11px] text-slate-200 overflow-x-auto">${escapeHtml(prettyPayload(job.payload))}</pre>
      </div>

      ${cancelFooter}
    `;

    const cancelBtn = document.getElementById("modal-cancel-job");
    if (cancelBtn) {
      cancelBtn.addEventListener("click", () => cancelJob(job.id));
    }
  } catch (err) {
    bodyEl.innerHTML = `<div class="text-rose-400 py-4">Failed to load job #${jobId}: ${escapeHtml(err.message)}</div>`;
  }
}

function renderAll(data) {
  state.latest = data;
  if (Array.isArray(data.tasks) && data.tasks.length > 0) {
    renderTaskFormOptions(data.tasks);
  }
  renderConfigAndKpis(data);
  renderWorkers(data);
  renderJobs(data);
  renderEvents(data);
  renderTerminals(data);
}

// ---------- SSE Connection ----------

function connectStream() {
  const dot = document.getElementById("sse-dot");
  const statusEl = document.getElementById("sse-status");

  const source = new EventSource("/api/stream");

  source.onopen = () => {
    dot.className = "w-2 h-2 rounded-full bg-emerald-400 animate-pulse";
    statusEl.className = "text-emerald-300";
    statusEl.textContent = "LIVE STREAM";
  };

  source.onmessage = (event) => {
    try {
      const snapshot = JSON.parse(event.data);
      showSystemAlert("");
      renderAll(snapshot);
    } catch (err) {
      console.error("Failed to parse SSE payload:", err);
    }
  };

  source.addEventListener("db_error", (event) => {
    try {
      const err = JSON.parse(event.data);
      showSystemAlert(`Database error: ${err.detail || "Unable to query PostgreSQL"}`);
    } catch {
      showSystemAlert("Unable to query PostgreSQL");
    }
  });

  source.onerror = () => {
    dot.className = "w-2 h-2 rounded-full bg-rose-500";
    statusEl.className = "text-rose-400";
    statusEl.textContent = "RECONNECTING";
  };
}

// ---------- Event Bindings ----------

document.getElementById("task-select").addEventListener("change", (e) => {
  state.selectedTask = e.target.value;
  renderPayloadFieldsForSelectedTask();
});

document.getElementById("dynamic-payload-fields").addEventListener("input", () => {
  showFormError("");
});

document.getElementById("submit-job-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  showFormError("");
  const payload = collectPayloadFromForm();
  const priRaw = Number(document.getElementById("job-priority").value);
  const priority = Number.isInteger(priRaw) ? priRaw : 0;
  try {
    await submitTaskJob(state.selectedTask, payload, priority);
  } catch (err) {
    showFormError(err.message);
    showToast(`Validation / submit error: ${err.message}`, "danger");
  }
});

document.getElementById("btn-run-recovery").addEventListener("click", runManualRecovery);
document.getElementById("btn-spawn-worker").addEventListener("click", spawnWorker);
document.getElementById("btn-clear-exited").addEventListener("click", clearExitedPanes);

document.getElementById("btn-race").addEventListener("click", async () => {
  try {
    await Promise.all([
      submitTaskJob("wait", { seconds: 4 }),
      submitTaskJob("wait", { seconds: 4 }),
    ]);
    showToast("Dispatched 2 concurrent 4s wait jobs (SKIP LOCKED test)", "info");
  } catch (err) {
    showToast(`Race scenario failed: ${err.message}`, "danger");
  }
});

document.getElementById("btn-burst").addEventListener("click", async () => {
  try {
    await Promise.all([
      submitTaskJob("wait", { seconds: 3 }),
      submitTaskJob("wait", { seconds: 4 }),
      submitTaskJob("wait", { seconds: 3 }),
      submitTaskJob("wait", { seconds: 5 }),
      submitTaskJob("wait", { seconds: 2 }),
    ]);
    showToast("Dispatched 5-job burst to queue", "info");
  } catch (err) {
    showToast(`Burst failed: ${err.message}`, "danger");
  }
});

document.getElementById("btn-timeout").addEventListener("click", async () => {
  try {
    await submitTaskJob("wait", { seconds: 15 });
    showToast("Dispatched 15s wait job — triggers 10s worker timeout", "warn");
  } catch (err) {
    showToast(`Timeout scenario failed: ${err.message}`, "danger");
  }
});

document.getElementById("btn-child-timeout").addEventListener("click", async () => {
  try {
    await submitTaskJob("spawn_child", { seconds: 15 });
    showToast("Dispatched 15s spawn_child job — tests os.killpg on parent + child", "warn");
  } catch (err) {
    showToast(`Child timeout scenario failed: ${err.message}`, "danger");
  }
});

document.getElementById("toggle-offline").addEventListener("change", (e) => {
  state.showOfflineWorkers = e.target.checked;
  if (state.latest) renderWorkers(state.latest);
});

document.getElementById("job-filters").addEventListener("click", (e) => {
  const btn = e.target.closest(".filter-btn");
  if (!btn) return;
  state.jobFilter = btn.dataset.filter;
  document.querySelectorAll(".filter-btn").forEach((b) => {
    const active = b.dataset.filter === state.jobFilter;
    b.className = active
      ? "filter-btn px-2 py-1 rounded bg-slate-700 text-slate-100 cursor-pointer"
      : "filter-btn px-2 py-1 rounded text-slate-400 hover:bg-slate-800 cursor-pointer";
  });
  if (state.latest) renderJobs(state.latest);
});

document.getElementById("jobs-tbody").addEventListener("click", (e) => {
  const cancelBtn = e.target.closest('[data-action="cancel-job"]');
  if (cancelBtn) {
    e.stopPropagation();
    cancelJob(Number(cancelBtn.dataset.jobId));
    return;
  }
  const pauseBtn = e.target.closest('[data-action="pause-job"]');
  if (pauseBtn) {
    e.stopPropagation();
    pauseJob(Number(pauseBtn.dataset.jobId));
    return;
  }
  const resumeBtn = e.target.closest('[data-action="resume-job"]');
  if (resumeBtn) {
    e.stopPropagation();
    resumeJob(Number(resumeBtn.dataset.jobId));
    return;
  }
  const inspectBtn = e.target.closest('[data-action="inspect-job"]');
  if (inspectBtn) {
    e.stopPropagation();
    openJobInspector(Number(inspectBtn.dataset.jobId));
    return;
  }
  const row = e.target.closest("[data-job-row]");
  if (row) {
    openJobInspector(Number(row.dataset.jobRow));
  }
});

document.getElementById("workers-container").addEventListener("click", (e) => {
  const btn = e.target.closest(".worker-action-btn");
  if (!btn) return;
  const pid = Number(btn.dataset.pid);
  if (btn.dataset.action === "stop") stopWorker(pid);
  if (btn.dataset.action === "kill") killWorker(pid);
});

document.getElementById("terminals-grid").addEventListener("click", (e) => {
  const btn = e.target.closest(".term-action-btn");
  if (!btn) return;
  const pid = Number(btn.dataset.pid);
  if (btn.dataset.action === "stop") stopWorker(pid);
  if (btn.dataset.action === "kill") killWorker(pid);
  if (btn.dataset.action === "dismiss") dismissWorkerPane(pid);
});

document.getElementById("terminal-tabs").addEventListener("click", (e) => {
  const btn = e.target.closest(".term-tab");
  if (!btn) return;
  state.selectedTerminalPid = btn.dataset.pid === "ALL" ? "ALL" : Number(btn.dataset.pid);
  if (state.latest) renderTerminals(state.latest);
});

document.getElementById("modal-close").addEventListener("click", closeJobInspector);
document.getElementById("job-modal").addEventListener("click", (e) => {
  if (e.target.id === "job-modal") closeJobInspector();
});
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape" && state.inspectedJobId !== null) {
    closeJobInspector();
  }
});

// ---------- Race Condition Lab & Race Theater ----------

const RACE_LAB_DEFS = [
  {
    id: "claim_contention",
    title: "1. Multi-Worker Claim Contention",
    analogue: "SMP runqueue contention",
    desc: "3 real workers woken via SIGUSR2 race for 2 jobs; compare unprotected SELECT->UPDATE vs. FOR UPDATE SKIP LOCKED.",
  },
  {
    id: "claim_vs_cancel",
    title: "2. Claim vs. Cancel Race",
    analogue: "kill() vs. dispatch",
    desc: "Worker claim races cancellation on a QUEUED job; naive creates a ghost process, guarded allows exactly one winner.",
  },
  {
    id: "epoch_fencing",
    title: "3. Zombie Worker & Epoch Fencing",
    analogue: "Split-brain / seqlock lease fencing",
    desc: "SIGSTOP freezes Worker A; recovery bumps epoch & kills orphan PGID; SIGCONT tests late zombie write vs. epoch fence.",
  },
  {
    id: "concurrent_recovery",
    title: "4. Concurrent Recovery",
    analogue: "Thundering-herd reaper / double-requeue",
    desc: "Victim worker dies via SIGKILL; 4 live workers woken by SIGUSR1 race to recover the abandoned job.",
  },
  {
    id: "heartbeat_vs_offline",
    title: "5. Heartbeat vs. Mark-Offline",
    analogue: "Lease expiration vs. late renew",
    desc: "SIGSTOP stalls worker past stale TTL; recovery marks OFFLINE; SIGCONT fires late heartbeat (resurrect vs. STONITH).",
  },
  {
    id: "child_exit_vs_killpg",
    title: "6. Child Exit vs. Timeout os.killpg",
    analogue: "waitpid() reaping vs. timer kill",
    desc: "Job runtime straddles worker timeout; guarded serializes poll() + killpg + reap cleanly with zero zombies.",
  },
];

const raceTheater = {
  runId: null,
  race: null,
  mode: "guarded",
  status: "idle",
  events: [],
  displayedEvents: [],
  verdict: null,
  codeDiff: "",
  jobIds: [],
  selectedSeq: null,
  source: null,
  replayTimers: [],
  docked: false,
  cardModes: {
    claim_contention: "guarded",
    claim_vs_cancel: "guarded",
    epoch_fencing: "guarded",
    concurrent_recovery: "guarded",
    heartbeat_vs_offline: "guarded",
    child_exit_vs_killpg: "guarded",
  },
};

function renderRaceLabCards() {
  const grid = document.getElementById("race-lab-grid");
  if (!grid) return;

  grid.innerHTML = RACE_LAB_DEFS.map((r) => {
    const mode = raceTheater.cardModes[r.id] || "guarded";
    return `
      <div data-race-card="${r.id}" class="rounded-lg border border-borderline bg-panel/75 p-3.5 flex flex-col justify-between gap-3">
        <div>
          <div class="flex items-start justify-between gap-2">
            <h3 class="font-mono text-xs font-semibold text-slate-100">${escapeHtml(r.title)}</h3>
            <span class="text-[9px] font-mono px-1.5 py-0.5 rounded bg-slate-800 text-sky-300 border border-slate-700 shrink-0">${escapeHtml(r.analogue)}</span>
          </div>
          <p class="mt-1.5 text-[11px] text-slate-400 leading-relaxed">${escapeHtml(r.desc)}</p>
        </div>

        <div class="space-y-2">
          <div data-race-result="${r.id}" class="rounded-md border border-borderline/70 bg-obsidian/80 px-2.5 py-2 text-[11px] font-mono text-slate-500">
            Ready — select mode &amp; click Run Race
          </div>
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="inline-flex rounded-md border border-borderline bg-obsidian p-0.5 text-[10px] font-mono">
              ${["naive", "guarded", "both"]
                .map(
                  (m) => `
                <button type="button" data-card-mode="${r.id}:${m}" class="px-2 py-0.5 rounded cursor-pointer ${
                  mode === m ? "bg-slate-700 text-slate-100" : "text-slate-400 hover:text-slate-200"
                }">${m.charAt(0).toUpperCase() + m.slice(1)}</button>`
                )
                .join("")}
            </div>
            <button
              type="button"
              data-race-run="${r.id}"
              class="px-3 py-1 rounded bg-sky-500/15 hover:bg-sky-500/25 text-sky-300 border border-sky-500/40 text-[11px] font-mono font-medium transition cursor-pointer"
            >
              Run Race
            </button>
          </div>
        </div>
      </div>`;
  }).join("");
}

function clearReplayTimers() {
  for (const t of raceTheater.replayTimers) {
    clearTimeout(t);
  }
  raceTheater.replayTimers = [];
}

function closeRaceSse() {
  if (raceTheater.source) {
    raceTheater.source.close();
    raceTheater.source = null;
  }
}

function setTheaterDocked(docked) {
  raceTheater.docked = docked;
  const modal = document.getElementById("race-theater-modal");
  const dock = document.getElementById("race-theater-dock");
  if (docked) {
    modal.classList.add("hidden");
    dock.classList.remove("hidden");
  } else {
    dock.classList.add("hidden");
    modal.classList.remove("hidden");
  }
}

function closeRaceTheater() {
  clearReplayTimers();
  closeRaceSse();
  document.getElementById("race-theater-modal").classList.add("hidden");
  document.getElementById("race-theater-dock").classList.add("hidden");
  raceTheater.docked = false;
}

function updateTheaterChrome() {
  const def = RACE_LAB_DEFS.find((r) => r.id === raceTheater.race);
  document.getElementById("rt-title").textContent = def ? def.title : raceTheater.race || "—";
  document.getElementById("rt-analogue").textContent = def ? def.analogue : "";
  document.getElementById("rt-dock-title").textContent = def ? def.title : "Race Theater";
  document.getElementById("rt-dock-status").textContent = `${raceTheater.mode} · ${raceTheater.status} (${raceTheater.displayedEvents.length} events)`;

  const pill = document.getElementById("rt-status-pill");
  const isRunning = raceTheater.status === "running";
  if (isRunning) {
    pill.className = "text-[10px] px-2 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/35";
    pill.textContent = "RUNNING LIVE";
  } else if (raceTheater.status === "aborted") {
    pill.className = "text-[10px] px-2 py-0.5 rounded bg-rose-500/15 text-rose-300 border border-rose-500/35";
    pill.textContent = "ABORTED";
  } else if (raceTheater.status === "completed") {
    pill.className = "text-[10px] px-2 py-0.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/35";
    pill.textContent = "COMPLETED";
  } else {
    pill.className = "text-[10px] px-2 py-0.5 rounded bg-slate-800 text-slate-300 border border-slate-700";
    pill.textContent = raceTheater.status.toUpperCase();
  }

  document.getElementById("rt-btn-abort").classList.toggle("hidden", !isRunning);
  document.getElementById("rt-dock-abort").classList.toggle("hidden", !isRunning);
  document.getElementById("rt-btn-replay").classList.toggle("hidden", isRunning || raceTheater.events.length === 0);

  document.querySelectorAll(".rt-mode-btn").forEach((b) => {
    const active = b.dataset.rtMode === raceTheater.mode;
    b.className = active
      ? "rt-mode-btn px-2.5 py-1 rounded bg-slate-700 text-slate-100 cursor-pointer"
      : "rt-mode-btn px-2.5 py-1 rounded text-slate-400 hover:text-slate-200 cursor-pointer";
  });

  const verdictBar = document.getElementById("rt-verdict");
  const verdictText = document.getElementById("rt-verdict-text");
  if (raceTheater.verdict) {
    const v = raceTheater.verdict;
    if (v.violation_observed) {
      verdictBar.className = "px-4 py-2.5 border-b border-rose-500/40 bg-rose-950/30 font-mono text-xs text-rose-200 flex flex-wrap items-center justify-between gap-2";
    } else if (v.passed) {
      verdictBar.className = "px-4 py-2.5 border-b border-emerald-500/40 bg-emerald-950/25 font-mono text-xs text-emerald-200 flex flex-wrap items-center justify-between gap-2";
    } else {
      verdictBar.className = "px-4 py-2.5 border-b border-borderline bg-obsidian/80 font-mono text-xs text-slate-300 flex flex-wrap items-center justify-between gap-2";
    }
    verdictText.textContent = v.headline || "Completed";
  } else {
    verdictBar.className = "px-4 py-2.5 border-b border-borderline bg-obsidian/80 font-mono text-xs text-slate-300 flex flex-wrap items-center justify-between gap-2";
    verdictText.textContent = isRunning ? "Streaming real worker & PostgreSQL events..." : "Ready";
  }

  const jobLinksEl = document.getElementById("rt-job-links");
  jobLinksEl.innerHTML = (raceTheater.jobIds || [])
    .map(
      (jid) =>
        `<button type="button" data-rt-inspect="${jid}" class="px-2 py-0.5 rounded bg-obsidian hover:bg-slate-800 text-sky-300 border border-borderline text-[11px] cursor-pointer">Inspect #${jid}</button>`
    )
    .join("");

  renderTheaterEvidenceAndDiff();
}

function renderTheaterEvidenceAndDiff() {
  const evHost = document.getElementById("rt-job-evidence");
  const diffHost = document.getElementById("rt-code-diff");
  const v = raceTheater.verdict;

  let rows = [];
  let offsetSummaries = [];
  let calibration = null;
  if (v && Array.isArray(v.job_evidence)) {
    rows = v.job_evidence.map((r) => ({ ...r, phase: v.mode || raceTheater.mode }));
    calibration = v.calibration || null;
    if (Array.isArray(v.per_offset_summary)) {
      offsetSummaries = v.per_offset_summary.map((s) => ({ ...s, phase: v.mode || raceTheater.mode }));
    }
  } else if (v && Array.isArray(v.phases)) {
    for (const ph of v.phases) {
      if (ph.calibration) calibration = ph.calibration;
      if (Array.isArray(ph.job_evidence)) {
        for (const r of ph.job_evidence) {
          rows.push({ ...r, phase: ph.mode });
        }
      }
      if (Array.isArray(ph.per_offset_summary)) {
        for (const s of ph.per_offset_summary) {
          offsetSummaries.push({ ...s, phase: ph.mode });
        }
      }
    }
  }

  if (rows.length > 0) {
    evHost.classList.remove("hidden");
    const offsetTable =
      offsetSummaries.length > 0
        ? `<div class="text-[10px] text-slate-400 uppercase tracking-wider mt-2">Per-Offset Summary</div>
           <div class="overflow-x-auto rounded-lg border border-borderline bg-obsidian">
             <table class="w-full text-left text-[10px]">
               <thead class="border-b border-borderline text-slate-500">
                 <tr>
                   <th class="p-1.5">Mode</th>
                   <th class="p-1.5">Off</th>
                   <th class="p-1.5">Done</th>
                   <th class="p-1.5">T/O</th>
                   <th class="p-1.5">Fail</th>
                   <th class="p-1.5">2×Wr</th>
                   <th class="p-1.5">Bad</th>
                 </tr>
               </thead>
               <tbody class="divide-y divide-borderline/50">
                 ${offsetSummaries
                   .map(
                     (s) => `<tr class="${s.inconsistent > 0 || s.double_writes > 0 ? "text-rose-300" : "text-slate-300"}">
                       <td class="p-1.5">${escapeHtml(s.phase)}</td>
                       <td class="p-1.5">${s.offset_ms >= 0 ? "+" : ""}${s.offset_ms}ms</td>
                       <td class="p-1.5">${s.completed}</td>
                       <td class="p-1.5">${s.timed_out}</td>
                       <td class="p-1.5">${s.failed}</td>
                       <td class="p-1.5">${s.double_writes}</td>
                       <td class="p-1.5">${s.inconsistent}</td>
                     </tr>`
                   )
                   .join("")}
               </tbody>
             </table>
           </div>`
        : "";

    const calLine = calibration
      ? `<div class="text-[10px] text-slate-400">Calibrated exit latency: median ${calibration.median_ms}ms (spread ${calibration.spread_ms}ms) · offsets: ${calibration.offsets_ms.map((o) => `${o >= 0 ? "+" : ""}${o}ms`).join(", ")}</div>`
      : "";

    evHost.innerHTML = `
      <div class="text-[10px] text-slate-400 uppercase tracking-wider">Per-Job Ground-Truth Evidence</div>
      ${calLine}
      <div class="overflow-x-auto rounded-lg border border-borderline bg-obsidian">
        <table class="w-full text-left text-[10px]">
          <thead class="border-b border-borderline text-slate-500">
            <tr>
              <th class="p-1.5">Job</th>
              <th class="p-1.5">Off</th>
              <th class="p-1.5">Exit/Sig</th>
              <th class="p-1.5">WD</th>
              <th class="p-1.5">Wr</th>
              <th class="p-1.5">Final</th>
              <th class="p-1.5">Reap</th>
            </tr>
          </thead>
          <tbody class="divide-y divide-borderline/50">
            ${rows
              .map((r) => {
                const bad = r.writes_accepted > 1 || !r.consistent || !r.reaped;
                const rowCls = bad ? "text-rose-300 bg-rose-950/20" : "text-slate-300";
                const tag = r.sigstop_tested ? " (SIGSTOP)" : "";
                return `<tr class="${rowCls}">
                  <td class="p-1.5 font-semibold">#${r.job_id}${tag}</td>
                  <td class="p-1.5">${r.offset_ms >= 0 ? "+" : ""}${r.offset_ms}ms</td>
                  <td class="p-1.5">${r.exit_code ?? "—"}/${escapeHtml(r.exit_signal || "—")}</td>
                  <td class="p-1.5">${r.watchdog_fired ? "Fired" : "No"}</td>
                  <td class="p-1.5">${r.writes_accepted}/${r.writes_attempted}</td>
                  <td class="p-1.5">${escapeHtml(r.final_status)}</td>
                  <td class="p-1.5">${r.reaped ? "OK" : "ZOMBIE"}</td>
                </tr>
                <tr class="${rowCls} border-b border-borderline/60">
                  <td colspan="7" class="px-1.5 pb-1.5 pt-0 text-[9px] opacity-85">${escapeHtml(r.reason || "")}</td>
                </tr>`;
              })
              .join("")}
          </tbody>
        </table>
      </div>
      ${offsetTable}`;
  } else {
    evHost.classList.add("hidden");
    evHost.innerHTML = "";
  }

  if (raceTheater.codeDiff) {
    diffHost.classList.remove("hidden");
    const linesHtml = raceTheater.codeDiff
      .split("\n")
      .map((line) => {
        const cls = line.startsWith("-")
          ? "text-rose-300"
          : line.startsWith("+")
            ? "text-emerald-300"
            : "text-slate-300";
        return `<div class="${cls}">${escapeHtml(line)}</div>`;
      })
      .join("");
    diffHost.innerHTML = `
      <div class="text-[10px] text-slate-400 uppercase tracking-wider">Naive (-) vs. Guarded (+) Diff</div>
      <pre class="rounded-lg border border-borderline bg-obsidian p-2.5 text-[10px] overflow-x-auto leading-relaxed">${linesHtml}</pre>`;
  } else {
    diffHost.classList.add("hidden");
    diffHost.innerHTML = "";
  }
}

function eventVisualMeta(ev) {
  switch (ev.kind) {
    case "write_rejected_fenced":
      return { color: "#f59e0b", tag: "FENCED", fill: "#451a03" };
    case "orphan_killed":
      return { color: "#fb7185", tag: "ORPHAN KILLED", fill: "#4c0519" };
    case "epoch_bump":
      return { color: "#38bdf8", tag: `EP ${ev.data?.epoch ?? "+1"}`, fill: "#082f49" };
    case "lock_acquired":
      return { color: "#a855f7", tag: "NAIVE CLAIM", fill: "#3b0764" };
    case "write_accepted":
      return { color: "#34d399", tag: "ACCEPTED", fill: "#064e3b" };
    case "signal_sent":
    case "wake_signal":
      return { color: "#f472b6", tag: ev.data?.signal || "SIG", fill: "#500724" };
    case "signal_received":
      return { color: "#60a5fa", tag: "RECV", fill: "#172554" };
    case "naive_watchdog_fired":
      return { color: "#f43f5e", tag: "WATCHDOG", fill: "#4c0519" };
    case "timeout_lost_race":
      return { color: "#fbbf24", tag: "T/O LOST", fill: "#451a03" };
    case "child_reaped":
      return { color: "#22d3ee", tag: "REAPED", fill: "#083344" };
    case "reaped":
    case "child_exit":
      return { color: "#34d399", tag: "EXIT", fill: "#064e3b" };
    case "worker_declared_offline":
      return { color: "#fb7185", tag: "OFFLINE", fill: "#4c0519" };
    case "state_change":
      return { color: "#38bdf8", tag: ev.data?.status || "STATE", fill: "#0c4a6e" };
    case "phase_start":
      return { color: "#fbbf24", tag: "PHASE", fill: "#451a03" };
    case "verdict":
      return { color: "#10b981", tag: "VERDICT", fill: "#064e3b" };
    default:
      return { color: "#94a3b8", tag: ev.kind.toUpperCase(), fill: "#1e293b" };
  }
}

function renderTheaterEventInspector(ev) {
  const el = document.getElementById("rt-event-detail");
  if (!ev) {
    el.innerHTML = `<div class="text-slate-500 text-[11px]">Click any event node in the SVG timeline to inspect its SQL guard, signal, PID, PGID, and epoch.</div>`;
    return;
  }
  const d = ev.data || {};
  el.innerHTML = `
    <div class="rounded-lg border border-borderline bg-obsidian p-3 space-y-2">
      <div class="flex items-center justify-between gap-2">
        <span class="text-sky-300 font-semibold">#${ev.seq} · ${escapeHtml(ev.kind)}</span>
        <span class="text-[11px] text-slate-400">t = ${ev.t_ms} ms</span>
      </div>
      <div class="text-slate-200 leading-relaxed">${escapeHtml(ev.label)}</div>
    </div>
    <div class="grid grid-cols-2 gap-2 rounded-lg border border-borderline bg-obsidian p-3 text-[11px]">
      <div><span class="text-slate-500">Lane:</span> <span class="text-slate-200">${escapeHtml(ev.lane)}</span></div>
      <div><span class="text-slate-500">Job ID:</span> <span class="text-slate-200">${d.job_id ?? "—"}</span></div>
      <div><span class="text-slate-500">PID:</span> <span class="text-slate-200">${d.pid ?? "—"}</span></div>
      <div><span class="text-slate-500">PGID:</span> <span class="text-slate-200">${d.pgid ?? "—"}</span></div>
      <div><span class="text-slate-500">Epoch:</span> <span class="text-slate-200">${d.epoch ?? "—"}</span></div>
      <div><span class="text-slate-500">Signal:</span> <span class="text-slate-200">${escapeHtml(d.signal || "—")}</span></div>
      <div><span class="text-slate-500">Status:</span> <span class="text-slate-200">${escapeHtml(d.status || "—")}</span></div>
      <div><span class="text-slate-500">Rows:</span> <span class="text-slate-200">${d.rows ?? "—"}</span></div>
    </div>
    ${
      d.sql
        ? `<div>
             <div class="text-[10px] text-slate-500 uppercase mb-1">SQL / Guard</div>
             <pre class="rounded-lg border border-borderline bg-obsidian p-2.5 text-[10px] text-amber-200 whitespace-pre-wrap">${escapeHtml(d.sql)}</pre>
           </div>`
        : ""
    }
  `;
}

function renderTheaterSvg() {
  const host = document.getElementById("rt-svg-host");
  const events = raceTheater.displayedEvents;
  document.getElementById("rt-event-count").textContent = `${events.length} event${events.length === 1 ? "" : "s"}`;

  if (events.length === 0) {
    host.innerHTML = `<div class="text-xs font-mono text-slate-500 py-12 text-center">Waiting for real OS &amp; PostgreSQL events...</div>`;
    return;
  }

  // Ordered lanes: orchestrator, postgres, then worker:* sorted by PID
  const laneSet = new Set(["orchestrator", "postgres"]);
  for (const ev of events) {
    if (ev.lane) laneSet.add(ev.lane);
  }
  const lanes = Array.from(laneSet).sort((a, b) => {
    const rank = (x) => (x === "orchestrator" ? 0 : x === "postgres" ? 1 : 2);
    if (rank(a) !== rank(b)) return rank(a) - rank(b);
    return a.localeCompare(b);
  });

  const leftPad = 145;
  const rightPad = 70;
  const topPad = 36;
  const laneHeight = 62;
  const colStep = 84;
  const width = Math.max(760, leftPad + events.length * colStep + rightPad);
  const height = topPad + lanes.length * laneHeight + 28;

  const laneY = new Map();
  lanes.forEach((l, i) => laneY.set(l, topPad + i * laneHeight + laneHeight / 2));

  let svg = `<svg width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" class="font-mono select-none">`;
  svg += `<defs><marker id="rt-arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 1 L 10 5 L 0 9 z" fill="#f472b6"/></marker></defs>`;

  // Lane backgrounds & labels
  lanes.forEach((l, idx) => {
    const y = laneY.get(l);
    const bandY = topPad + idx * laneHeight;
    svg += `<rect x="0" y="${bandY}" width="${width}" height="${laneHeight}" fill="${idx % 2 === 0 ? "#080d16" : "#0b111c"}" />`;
    svg += `<line x1="${leftPad}" y1="${y}" x2="${width - 20}" y2="${y}" stroke="#1e293b" stroke-width="1.5" stroke-dasharray="4 4" />`;
    svg += `<text x="14" y="${y + 4}" fill="#cbd5e1" font-size="11" font-weight="600">${escapeHtml(l)}</text>`;
  });

  // Event nodes & signal arrows
  events.forEach((ev, idx) => {
    const x = leftPad + idx * colStep + 34;
    const y = laneY.get(ev.lane) ?? topPad + 30;
    const meta = eventVisualMeta(ev);
    const selected = raceTheater.selectedSeq === ev.seq;

    // Time tick along top axis
    svg += `<line x1="${x}" y1="22" x2="${x}" y2="${height - 12}" stroke="#0f172a" stroke-width="1" />`;
    svg += `<text x="${x}" y="16" text-anchor="middle" fill="#64748b" font-size="9">${ev.t_ms}ms</text>`;

    // Signal arrow from orchestrator to target worker:<pid>
    if ((ev.kind === "signal_sent" || ev.kind === "wake_signal") && ev.data?.pid) {
      const targetLane = `worker:${ev.data.pid}`;
      if (laneY.has(targetLane)) {
        const ty = laneY.get(targetLane);
        svg += `<line x1="${x}" y1="${y + 10}" x2="${x}" y2="${ty - 12}" stroke="#f472b6" stroke-width="1.5" marker-end="url(#rt-arrow)" />`;
      }
    }

    // Node pill + circle
    svg += `<g data-rt-seq="${ev.seq}" class="cursor-pointer">`;
    svg += `<circle cx="${x}" cy="${y}" r="${selected ? 11 : 8}" fill="${meta.fill}" stroke="${meta.color}" stroke-width="${selected ? 2.5 : 1.8}" />`;
    svg += `<text x="${x}" y="${y + 3}" text-anchor="middle" fill="${meta.color}" font-size="8" font-weight="700">${ev.seq}</text>`;
    svg += `<rect x="${x - 34}" y="${y + 12}" width="68" height="15" rx="3" fill="${meta.fill}" stroke="${meta.color}" stroke-opacity="0.5" />`;
    svg += `<text x="${x}" y="${y + 22}" text-anchor="middle" fill="${meta.color}" font-size="8" font-weight="600">${escapeHtml(meta.tag.slice(0, 11))}</text>`;
    svg += `</g>`;
  });

  svg += `</svg>`;
  host.innerHTML = svg;
  host.scrollLeft = host.scrollWidth;
}

function updateCardSummaryFromVerdict(raceId, verdict) {
  const resultBox = document.querySelector(`[data-race-result="${raceId}"]`);
  if (!resultBox || !verdict) return;
  if (verdict.violation_observed) {
    resultBox.className = "rounded-md border border-rose-500/40 bg-rose-500/10 px-2.5 py-2 text-[11px] font-mono text-rose-200";
  } else if (verdict.passed) {
    resultBox.className = "rounded-md border border-emerald-500/35 bg-emerald-500/10 px-2.5 py-2 text-[11px] font-mono text-emerald-200";
  } else {
    resultBox.className = "rounded-md border border-amber-500/35 bg-amber-500/10 px-2.5 py-2 text-[11px] font-mono text-amber-200";
  }
  resultBox.textContent = verdict.headline || "Done";
}

async function startRaceRun(raceId, mode, { openModal = true } = {}) {
  clearReplayTimers();
  closeRaceSse();

  const res = await apiRequest(`/api/races/${raceId}/start?mode=${encodeURIComponent(mode)}`, "POST");
  raceTheater.runId = res.run_id;
  raceTheater.race = raceId;
  raceTheater.mode = mode;
  raceTheater.status = "running";
  raceTheater.events = [];
  raceTheater.displayedEvents = [];
  raceTheater.verdict = null;
  raceTheater.codeDiff = "";
  raceTheater.jobIds = [];
  raceTheater.selectedSeq = null;

  apiRequest(`/api/races/runs/${res.run_id}`)
    .then((snap) => {
      if (snap && snap.code_diff) {
        raceTheater.codeDiff = snap.code_diff;
        renderTheaterEvidenceAndDiff();
      }
    })
    .catch(() => {});

  if (openModal) {
    setTheaterDocked(false);
  }
  updateTheaterChrome();
  renderTheaterSvg();
  renderTheaterEventInspector(null);

  return new Promise((resolve) => {
    const src = new EventSource(`/api/races/runs/${res.run_id}/stream`);
    raceTheater.source = src;

    src.onmessage = (msg) => {
      try {
        const ev = JSON.parse(msg.data);
        raceTheater.events.push(ev);
        raceTheater.displayedEvents.push(ev);
        if (ev.data?.job_id && !raceTheater.jobIds.includes(ev.data.job_id)) {
          raceTheater.jobIds.push(ev.data.job_id);
        }
        updateTheaterChrome();
        renderTheaterSvg();
      } catch (err) {
        console.error("Race SSE parse error:", err);
      }
    };

    src.addEventListener("done", (msg) => {
      try {
        const snap = JSON.parse(msg.data);
        raceTheater.status = snap.status;
        raceTheater.verdict = snap.verdict;
        raceTheater.codeDiff = snap.code_diff || raceTheater.codeDiff;
        raceTheater.jobIds = snap.job_ids || raceTheater.jobIds;
        if (snap.verdict) {
          updateCardSummaryFromVerdict(raceId, snap.verdict);
        }
      } catch (err) {
        console.error("Race done parse error:", err);
      }
      closeRaceSse();
      updateTheaterChrome();
      renderTheaterSvg();
      resolve(raceTheater.verdict);
    });

    src.onerror = () => {
      closeRaceSse();
      resolve(raceTheater.verdict);
    };
  });
}

function replayRaceEvents() {
  if (raceTheater.events.length === 0) return;
  clearReplayTimers();
  raceTheater.displayedEvents = [];
  raceTheater.selectedSeq = null;
  renderTheaterSvg();
  renderTheaterEventInspector(null);

  const baseT = raceTheater.events[0].t_ms;
  raceTheater.events.forEach((ev) => {
    const delay = Math.max(0, ev.t_ms - baseT);
    const tid = setTimeout(() => {
      raceTheater.displayedEvents.push(ev);
      updateTheaterChrome();
      renderTheaterSvg();
    }, delay);
    raceTheater.replayTimers.push(tid);
  });
}

async function runAllRaces() {
  const allBtn = document.getElementById("btn-run-all-races");
  const summaryEl = document.getElementById("race-lab-summary");
  allBtn.disabled = true;
  allBtn.textContent = "Running All 6...";
  allBtn.classList.add("opacity-60");

  let passedCount = 0;
  try {
    for (let i = 0; i < RACE_LAB_DEFS.length; i++) {
      const def = RACE_LAB_DEFS[i];
      const mode = raceTheater.cardModes[def.id] || "guarded";
      summaryEl.textContent = `Running ${i + 1}/6: ${def.title} (${mode})...`;
      try {
        const verdict = await startRaceRun(def.id, mode, { openModal: i === 0 });
        if (verdict && verdict.passed) passedCount += 1;
      } catch (err) {
        showToast(`${def.id} failed: ${err.message}`, "danger");
      }
    }
    summaryEl.textContent = `Completed: ${passedCount}/${RACE_LAB_DEFS.length} runs passed`;
  } finally {
    allBtn.disabled = false;
    allBtn.textContent = "Run All 6 Races";
    allBtn.classList.remove("opacity-60");
  }
}

// Race Lab & Race Theater Event Bindings
document.getElementById("race-lab-grid").addEventListener("click", (e) => {
  const modeBtn = e.target.closest("[data-card-mode]");
  if (modeBtn) {
    const [raceId, mode] = modeBtn.dataset.cardMode.split(":");
    raceTheater.cardModes[raceId] = mode;
    renderRaceLabCards();
    return;
  }
  const runBtn = e.target.closest("[data-race-run]");
  if (runBtn) {
    const raceId = runBtn.dataset.raceRun;
    const mode = raceTheater.cardModes[raceId] || "guarded";
    startRaceRun(raceId, mode, { openModal: true }).catch((err) => {
      showToast(`Could not start race: ${err.message}`, "danger");
    });
  }
});

document.getElementById("btn-run-all-races").addEventListener("click", runAllRaces);

document.getElementById("rt-mode-group").addEventListener("click", (e) => {
  const btn = e.target.closest("[data-rt-mode]");
  if (!btn || raceTheater.status === "running") return;
  raceTheater.mode = btn.dataset.rtMode;
  if (raceTheater.race) {
    raceTheater.cardModes[raceTheater.race] = raceTheater.mode;
    renderRaceLabCards();
  }
  updateTheaterChrome();
});

document.getElementById("rt-btn-rerun").addEventListener("click", () => {
  if (!raceTheater.race || raceTheater.status === "running") return;
  startRaceRun(raceTheater.race, raceTheater.mode, { openModal: true }).catch((err) => {
    showToast(`Re-run failed: ${err.message}`, "danger");
  });
});

document.getElementById("rt-btn-replay").addEventListener("click", replayRaceEvents);

const handleAbort = async () => {
  if (!raceTheater.runId) return;
  try {
    await apiRequest(`/api/races/runs/${raceTheater.runId}/abort`, "POST");
    showToast("Race run aborted", "warn");
  } catch (err) {
    showToast(`Abort error: ${err.message}`, "danger");
  }
};
document.getElementById("rt-btn-abort").addEventListener("click", handleAbort);
document.getElementById("rt-dock-abort").addEventListener("click", handleAbort);

document.getElementById("rt-btn-dock").addEventListener("click", () => setTheaterDocked(true));
document.getElementById("rt-dock-expand").addEventListener("click", () => setTheaterDocked(false));
document.getElementById("rt-btn-close").addEventListener("click", closeRaceTheater);

document.getElementById("rt-svg-host").addEventListener("click", (e) => {
  const node = e.target.closest("[data-rt-seq]");
  if (!node) return;
  const seq = Number(node.dataset.rtSeq);
  raceTheater.selectedSeq = seq;
  const ev = raceTheater.displayedEvents.find((x) => x.seq === seq) || null;
  renderTheaterSvg();
  renderTheaterEventInspector(ev);
});

document.getElementById("rt-job-links").addEventListener("click", (e) => {
  const btn = e.target.closest("[data-rt-inspect]");
  if (!btn) return;
  openJobInspector(Number(btn.dataset.rtInspect));
});

renderRaceLabCards();

// Boot: load task schemas immediately even before first SSE tick, then connect SSE
apiRequest("/api/tasks")
  .then((res) => {
    if (Array.isArray(res.tasks)) renderTaskFormOptions(res.tasks);
  })
  .catch(() => {});

connectStream();
