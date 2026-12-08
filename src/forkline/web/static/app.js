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
  if (/Recovered abandoned|requeued/i.test(line)) {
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

async function submitTaskJob(taskName, payload) {
  const data = await apiRequest("/api/jobs", "POST", {
    task_name: taskName,
    payload,
  });
  showToast(`Job #${data.id} queued (${taskName})`, "info");
  return data;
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

      let statusNote = "";
      if (job.status === "TIMED_OUT" || job.timed_out_killpg) {
        statusNote = `<div class="text-[9px] text-rose-400/80 mt-0.5">os.killpg (10s TTL)</div>`;
      } else if (job.status === "FAILED" && job.exit_code !== null && job.exit_code !== undefined) {
        statusNote = `<div class="text-[9px] text-red-400/80 mt-0.5">exit code ${job.exit_code}</div>`;
      }

      const cancelBtn =
        job.status === "QUEUED"
          ? `<button type="button" data-action="cancel-job" data-job-id="${job.id}" class="px-2 py-0.5 rounded bg-slate-800 hover:bg-rose-500/20 text-slate-300 hover:text-rose-300 border border-borderline hover:border-rose-500/40 text-[10px] transition cursor-pointer">Cancel</button>`
          : "";

      return `
        <tr data-job-row="${job.id}" class="hover:bg-slate-800/35 transition cursor-pointer">
          <td class="py-2.5 px-3.5 text-slate-200 font-semibold whitespace-nowrap">#${job.id}${recoveredPill}</td>
          <td class="py-2.5 px-3 text-sky-300 whitespace-nowrap">${escapeHtml(job.task_name)}</td>
          <td class="py-2.5 px-3 text-slate-400 max-w-[170px] truncate" title="${escapeHtml(job.payload)}">${escapeHtml(job.payload)}</td>
          <td class="py-2.5 px-3 whitespace-nowrap">${statusBadgeHtml(job.status)}${statusNote}</td>
          <td class="py-2.5 px-3 text-slate-400 max-w-[160px] truncate">${job.worker_id ? escapeHtml(job.worker_id) : '<span class="text-slate-600">unassigned</span>'}</td>
          <td class="py-2.5 px-3 text-right text-slate-300 whitespace-nowrap">${formatDuration(job, data.server_time)}</td>
          <td class="py-2.5 px-3 text-right whitespace-nowrap space-x-1">
            ${cancelBtn}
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
  };

  listEl.innerHTML = events
    .map((ev) => {
      const cls = levelColor[ev.level] || levelColor.muted;
      return `
        <div class="px-2.5 py-1.5 rounded border ${cls} flex items-start justify-between gap-2">
          <span class="leading-snug">${escapeHtml(ev.message)}</span>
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
        <div><span class="text-slate-500">Priority:</span> <span class="text-slate-200">${job.priority}</span></div>
        <div class="col-span-2"><span class="text-slate-500">Worker ID:</span> <span class="text-slate-200">${escapeHtml(job.worker_id || "unassigned")}</span></div>
        <div class="col-span-2"><span class="text-slate-500">Created At:</span> <span class="text-slate-300">${escapeHtml(job.created_at || "—")}</span></div>
        <div class="col-span-2"><span class="text-slate-500">Started At:</span> <span class="text-slate-300">${escapeHtml(job.started_at || "—")}</span></div>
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
  try {
    await submitTaskJob(state.selectedTask, payload);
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

// Boot: load task schemas immediately even before first SSE tick, then connect SSE
apiRequest("/api/tasks")
  .then((res) => {
    if (Array.isArray(res.tasks)) renderTaskFormOptions(res.tasks);
  })
  .catch(() => {});

connectStream();
