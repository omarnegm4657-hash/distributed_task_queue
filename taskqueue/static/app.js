"use strict";

const node = id => document.getElementById(id);
const terminal = new Set(["succeeded", "failed"]);
const labels = {
  queued: "Queued", running: "Running", retry_wait: "Retrying", succeeded: "Completed",
  failed: "Failed", available: "Available", busy: "Busy", draining: "Draining", offline: "Offline"
};
const taskLabels = {sum_numbers: "Sum Numbers", word_count: "Word Count", count_primes: "Count Primes"};
const activityLabels = {
  submitted: "Task queued", claimed: "Task claimed", lease_expired: "Lease expired",
  retry_scheduled: "Retry scheduled", succeeded: "Result returned to broker", failed: "Task failed"
};
const formatNumber = new Intl.NumberFormat();
const pageSize = 15;
const remembered = readLocal();
let drafts = remembered.drafts;
let requestKey = remembered.requestKey;
let batchId = remembered.batchId;
let editedId = null;
let submitting = false;
let selected = null;
let page = 0;
let workerFilter = null;
let config = null;
let brokerAvailable = false;
let brokerOutdated = false;
let transferWindow = null;
let refreshing = false;
let refreshAgain = false;
let eventCursor = null;
let liveEvents = [];
let snapshotKey = "";
let priorWorkerStatus = new Map();
let tableKey = "";
let detailKey = "";
const resultNodes = new Map();
const workerNumbers = new Map(Array.isArray(remembered.workers) ? remembered.workers : []);
const taskNumbers = new Map();

function readLocal() {
  try {
    const saved = JSON.parse(localStorage.getItem("taskqueue.batch.v1"));
    if (saved && Array.isArray(saved.drafts)) return saved;
  } catch {}
  return {drafts: [], requestKey: null, batchId: null};
}

function saveLocal() {
  try {
    localStorage.setItem("taskqueue.batch.v1", JSON.stringify({drafts, requestKey, batchId, workers: [...workerNumbers]}));
  } catch {}
}

function newId() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), value => value.toString(16).padStart(2, "0")).join("");
}

function el(tag, text, CSS) {
  const element = document.createElement(tag);
  if (text != null) element.textContent = text;
  if (CSS) element.className = CSS;
  return element;
}

function button(text, CSS, action) {
  const element = el("button", text, CSS);
  element.type = "button";
  element.addEventListener("click", action);
  return element;
}

function taskName(name) {
  return taskLabels[name] || name;
}

function badge(state, text = labels[state] || state) {
  return el("span", text, "badge " + state);
}

function taskNumber(id, fallbackLength = 6) {
  const number = taskNumbers.get(id);
  return number ? "Task " + number : id.slice(0, fallbackLength);
}

function taskTitle(name, id, fallbackLength = 0) {
  return taskNumbers.has(id) ? taskNumber(id) + " · " + taskName(name) :
    taskName(name) + (fallbackLength ? " · " + taskNumber(id, fallbackLength) : "");
}

function numberTasks(ids) {
  ids.forEach((id, position) => taskNumbers.set(id, position + 1));
}

function workerLabel(session, name) {
  const number = workerNumbers.get(session);
  return number ? "Worker " + number : name;
}

function numberWorkers(workers) {
  const nextWorkers = workers.filter(worker => !workerNumbers.has(worker.session));
  if (!nextWorkers.length) return;
  nextWorkers.sort((a, b) => a.name.localeCompare(b.name) || a.session.localeCompare(b.session));
  let nextNumber = Math.max(0, ...workerNumbers.values()) + 1;
  for (const worker of nextWorkers) workerNumbers.set(worker.session, nextNumber++);
  saveLocal();
}

function timeLabel(seconds) {
  return new Date(seconds * 1000).toLocaleTimeString();
}

function elapsedLabel(seconds) {
  return seconds == null ? "—" : seconds.toFixed(1) + " s";
}

function taskDuration(task, now) {
  const attempts = task.history;
  if (!attempts.length) return null;
  return attempts.reduce((total, attempt) => total + Math.max(0, (attempt.ended ?? now) - attempt.started), 0);
}

function props(entries) {
  const list = el("dl", null, "properties");
  for (const [key, value] of entries) list.append(el("dt", key), el("dd", value));
  return list;
}

function processingLabel() {
  const label = el("span", null, "processing-label");
  label.append(el("span", null, "spinner"), el("span", "Processing"));
  return label;
}

async function api(path, options) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 9000);
  try {
    const response = await fetch(path, {cache: "no-store", signal: controller.signal, ...options});
    const data = await response.json();
    if (!response.ok) {
      const error = new Error(typeof data.detail === "string" ? data.detail : "Request failed");
      error.status = response.status;
      throw error;
    }
    return data;
  } finally {
    clearTimeout(timeout);
  }
}

async function optional(path) {
  try {
    return await api(path);
  } catch (error) {
    if (error.status === 404) return null;
    throw error;
  }
}

function connection(online, outdated = false) {
  const target = node("connection");
  target.textContent = online ? "Broker connected" : outdated ? "Broker update required" : "Broker unavailable";
  target.className = "connection " + (online ? "connected" : "offline");
  showMessage("broker-notice", online ? "" : outdated ?
    "You can draft tasks here. Starting a batch requires an updated broker." :
    "You can draft tasks while the broker reconnects.");
  if (brokerAvailable !== online || brokerOutdated !== outdated) {
    brokerAvailable = online;
    brokerOutdated = outdated;
    renderDrafts();
  }
}

const inputTypes = {
  sum_numbers: {
    example: {numbers: [1, 2, 3]}, label: "Numbers", help: "Enter integers separated by commas or spaces. An empty list totals zero.",
    show: args => args.numbers.join(", "),
    parse: value => {
      const numbers = value.trim() ? value.trim().split(/[\s,]+/).map(Number) : [];
      if (numbers.length > 10000 || numbers.some(n => !Number.isSafeInteger(n) || Math.abs(n) > 1e12)) {
        throw new Error("Enter up to 10,000 integers between −1,000,000,000,000 and 1,000,000,000,000.");
      }
      return {numbers};
    }
  },
  word_count: {
    example: {text: "Distributed systems course"}, label: "Text", help: "Paste the text you want to count. Up to 60,000 characters.",
    show: args => args.text,
    parse: text => {
      if (Array.from(text).length > 60000) throw new Error("Text exceeds 60,000 characters.");
      return {text};
    }
  },
  count_primes: {
    example: {limit: 200000}, label: "Upper limit", help: "Count primes from 1 through an integer between 2 and 5,000,000.",
    show: args => String(args.limit),
    parse: value => {
      const limit = Number(value);
      if (!Number.isInteger(limit) || limit < 2 || limit > 5000000) {
        throw new Error("Enter an integer between 2 and 5,000,000.");
      }
      return {limit};
    }
  }
};
const jsonInput = {label: "Arguments (JSON)", help: "Enter the task arguments as JSON.",
                   show: args => JSON.stringify(args, null, 2), parse: JSON.parse};

const taskCatalog = new Map(Object.entries(inputTypes).map(([name, type]) => [name, type.example]));

function populateTaskTypes(types) {
  const select = node("task-type");
  const previous = select.value;
  if (types) for (const {name, example} of types) taskCatalog.set(name, example);
  select.replaceChildren(...Array.from(taskCatalog.keys(), name => {
    const option = el("option", taskName(name));
    option.value = name;
    return option;
  }));
  if (taskCatalog.has(previous)) select.value = previous;
  else configureForm();
}

function configureForm(args) {
  const handler = node("task-type").value;
  const type = inputTypes[handler] || jsonInput;
  node("arguments-label").textContent = type.label;
  node("input-help").textContent = type.help;
  node("arguments").value = type.show(args ?? taskCatalog.get(handler));
  node("arguments").inputMode = handler === "count_primes" ? "numeric" : "text";
}

function showMessage(id, message = "") {
  const target = node(id);
  target.textContent = message;
  target.hidden = !message;
}

function preview(draft) {
  const args = draft.args;
  if (draft.task === "sum_numbers") {
    return args.numbers.length ? args.numbers.slice(0, 6).join(", ") +
      (args.numbers.length > 6 ? " · " + args.numbers.length + " numbers" : "") : "Empty list";
  }
  if (draft.task === "word_count") return args.text.length > 54 ? args.text.slice(0, 54) + "…" : args.text || "Empty text";
  if (draft.task === "count_primes") return "Range 1–" + formatNumber.format(args.limit);
  return "Custom arguments";
}

function renderDrafts() {
  const locked = submitting || Boolean(requestKey);
  const limit = config?.max_batch_tasks ?? 40;
  node("draft-count").textContent = drafts.length + " / " + limit;
  node("move-drafts").hidden = !(brokerOutdated && location.port === "8001" && localOrigin(8002) &&
    drafts.length && !locked && !editedId);
  node("submit-button").disabled = locked || (!editedId && drafts.length >= limit);
  node("task-type").disabled = locked;
  node("arguments").disabled = locked;
  node("cancel-edit").hidden = !editedId;
  node("compose-title").textContent = editedId ? "Edit pending task" : "Add a task";
  node("submit-button").textContent = editedId ? "Save changes" : "Add to pending";
  node("start-execution").disabled = !brokerAvailable || !drafts.length || submitting || Boolean(editedId);
  node("start-execution").textContent = submitting ? "Submitting…" : requestKey ? "Retry submission" : "Start Execution";
  const list = node("drafts");
  list.replaceChildren(...drafts.map((draft, position) => {
    const row = el("li", null, "draft");
    const details = el("div");
    details.append(el("strong", "Task " + (position + 1) + " · " + taskName(draft.task)), el("span", preview(draft), "meta"));
    const actions = el("div", null, "form-actions");
    const edit = button("Edit", "text-button", () => {
      editedId = draft.id;
      node("task-type").value = draft.task;
      configureForm(draft.args);
      showMessage("form-error");
      renderDrafts();
      node("arguments").focus();
    });
    const remove = button("Remove", "text-button", () => {
      drafts = drafts.filter(item => item.id !== draft.id);
      if (editedId === draft.id) {
        editedId = null;
        configureForm();
      }
      saveLocal();
      renderDrafts();
    });
    edit.disabled = remove.disabled = locked;
    actions.append(edit, remove);
    row.append(details, actions);
    return row;
  }));
  if (!drafts.length) list.append(el("li", "Add tasks to build your batch.", "muted"));
}

function localOrigin(port) {
  return location.protocol === "http:" && ["127.0.0.1", "localhost"].includes(location.hostname) ?
    "http://" + location.hostname + ":" + port : null;
}

node("move-drafts").addEventListener("click", () => {
  transferWindow = window.open(localOrigin(8002) + "/?move-drafts=1", "_blank");
  if (!transferWindow) showMessage("batch-message", "Allow the new tab to open, then try moving the drafts again.");
});

window.addEventListener("message", event => {
  const message = event.data;
  if (location.port === "8001" && event.origin === localOrigin(8002) && event.source === transferWindow) {
    if (message?.type === "taskqueue-ready") {
      event.source.postMessage({type: "taskqueue-drafts", drafts}, event.origin);
    } else if (message?.type === "taskqueue-copied") {
      showMessage("batch-message", "Drafts copied. Click Start Execution in the updated dashboard.");
    }
  }
  if (location.port !== "8002" || event.origin !== localOrigin(8001) || event.source !== window.opener ||
      message?.type !== "taskqueue-drafts" || !Array.isArray(message.drafts)) return;
  if (requestKey || submitting || editedId) {
    showMessage("batch-message", "Finish the current draft edit or submission, then try moving the drafts again.");
    return;
  }
  const combined = new Map(drafts.map(draft => [draft.id, draft]));
  for (const draft of message.drafts) {
    if (draft && typeof draft.id === "string" && taskCatalog.has(draft.task) &&
        draft.args && typeof draft.args === "object" && !combined.has(draft.id)) {
      combined.set(draft.id, draft);
    }
  }
  if (combined.size > (config?.max_batch_tasks ?? 40)) {
    showMessage("batch-message", "This transfer would exceed the pending batch limit. Remove some drafts and try again.");
    return;
  }
  drafts = [...combined.values()];
  saveLocal();
  renderDrafts();
  event.source.postMessage({type: "taskqueue-copied"}, event.origin);
  history.replaceState(null, "", location.pathname);
  window.opener = null;
});

node("task-type").addEventListener("change", () => {
  showMessage("form-error");
  configureForm();
});
node("cancel-edit").addEventListener("click", () => {
  editedId = null;
  configureForm();
  showMessage("form-error");
  renderDrafts();
});
node("task-form").addEventListener("submit", event => {
  event.preventDefault();
  if (node("submit-button").disabled) return;
  try {
    const task = node("task-type").value;
    const args = (inputTypes[task] || jsonInput).parse(node("arguments").value);
    const item = {id: editedId || newId(), task, args};
    if (editedId) drafts = drafts.map(draft => draft.id === editedId ? item : draft);
    else drafts.push(item);
    editedId = null;
    showMessage("form-error");
    showMessage("batch-message");
    saveLocal();
    renderDrafts();
  } catch (error) {
    showMessage("form-error", error.message);
  }
});

function selectBatch(id, taskIds) {
  numberTasks(taskIds);
  batchId = id;
  requestKey = null;
  drafts = [];
  page = 0;
  selected = null;
  node("task-detail").hidden = true;
  showMessage("batch-message");
  saveLocal();
  renderDrafts();
  refresh();
}

node("start-execution").addEventListener("click", async () => {
  if (node("start-execution").disabled) return;
  requestKey ||= newId();
  submitting = true;
  saveLocal();
  showMessage("batch-message");
  renderDrafts();
  try {
    const result = await api("/api/batches", {
      method: "POST",
      headers: {"Content-Type": "application/json", "Idempotency-Key": requestKey},
      body: JSON.stringify({tasks: drafts.map(({task, args}) => ({task, args}))})
    });
    selectBatch(result.id, result.task_ids);
  } catch (error) {
    if (error.status >= 400 && error.status < 500) {
      requestKey = null;
      showMessage("batch-message", error.message + " Your pending tasks are still here.");
    } else {
      showMessage("batch-message", "The broker did not confirm submission. Retry to recover this batch without duplicating tasks.");
    }
    saveLocal();
  } finally {
    submitting = false;
    renderDrafts();
  }
});

function viewTask(id) {
  selected = id;
  detailKey = "";
  node("detail-title").textContent = "Loading task";
  node("detail-state").replaceChildren();
  node("detail-body").replaceChildren();
  node("task-detail").hidden = false;
  node("task-detail").scrollIntoView({block: "nearest"});
  refresh();
}

function taskLink(id, text, CSS = "task-link") {
  const link = button(text, CSS, () => viewTask(id));
  link.title = id;
  return link;
}

function updateTotals(data) {
  const total = Object.values(data.counts).reduce((sum, count) => sum + count, 0);
  node("metrics").replaceChildren(...Object.entries({total, ...data.counts}).map(([state, count]) => {
    const card = el("div", null, "metric " + state);
    card.append(el("span", state === "total" ? "Total submitted" : labels[state]), el("strong", formatNumber.format(count)));
    return card;
  }));
  const connected = data.workers.filter(worker => worker.status !== "offline");
  const busy = connected.reduce((sum, worker) => sum + worker.assignments.length, 0);
  const available = connected.reduce((sum, worker) => sum + (worker.status === "draining" ? 0 :
    Math.max(0, worker.slots - worker.assignments.length)), 0);
  const count = data.counts.queued + data.counts.retry_wait;
  node("worker-summary").textContent = connected.length + " connected";
  node("queue-summary").textContent = data.counts.queued + " queued · " + data.counts.retry_wait + " retrying";
  node("capacity").replaceChildren(...[[connected.length, "online workers"], [busy, "busy slots"],
    [available, "available slots"]].map(([value, label]) => {
    const item = el("span");
    item.append(el("strong", value), " " + label);
    return item;
  }));
  const view = JSON.stringify([count, data.queue, data.workers]);
  if (snapshotKey === view) return;
  snapshotKey = view;
  const list = node("live-queue");
  const queue = data.queue.map(task => taskLink(task.id, taskTitle(task.handler, task.id, 6),
    "queue-link " + task.state));
  if (count > queue.length) queue.push(el("p", "+" + (count - queue.length) + " more", "meta"));
  if (!queue.length) queue.push(el("p", "Queue empty", "meta"));
  list.replaceChildren(...queue);
  renderWorkers(data.workers);
}

function showWorkerResults(worker) {
  workerFilter = worker;
  page = 0;
  node("worker-filter").hidden = !worker;
  node("worker-filter-label").textContent = worker ? "Completed by " + workerLabel(worker.session, worker.name) : "";
  if (worker) node("task-history").scrollIntoView({block: "nearest"});
  refresh();
}

function renderWorkers(workers) {
  const list = node("workers");
  const ordered = [...workers].sort((a, b) => workerNumbers.get(a.session) - workerNumbers.get(b.session));
  list.replaceChildren(...ordered.map(worker => {
    const card = el("article", null, "worker " + worker.status);
    card.dataset.session = worker.session;
    card.dataset.workerName = worker.name;
    card.dataset.status = worker.status;
    const heading = el("div", null, "worker-heading");
    const status = worker.status === "available" && !worker.assignments.length ? "Idle" : labels[worker.status];
    const title = el("h3", workerLabel(worker.session, worker.name));
    title.title = worker.name;
    heading.append(title, badge(worker.status, status));
    card.append(heading, el("p", worker.assignments.length + " / " + worker.slots + " slots in use", "meta"));
    if (worker.assignments.length && worker.status !== "offline") card.append(processingLabel());
    card.append(el("p", "Last seen " + timeLabel(worker.last_seen), "meta"));
    const links = el("div", null, "worker-links");
    for (const task of worker.assignments) {
      links.append(taskLink(task.task_id, taskTitle(task.handler, task.task_id, 6) + " · attempt " + task.attempt, "assignment"));
    }
    links.append(el("p", worker.completed_count + " completed", "meta"));
    for (const task of worker.completed_tasks) {
      links.append(taskLink(task.id, taskTitle(task.handler, task.id, 6), "completed-link"));
    }
    if (worker.completed_count) {
      links.append(button("View all completed", "text-button", () => showWorkerResults(worker)));
    }
    card.append(links);
    const previous = priorWorkerStatus.get(worker.session);
    if (previous && previous !== worker.status && !reducedMotion()) {
      card.animate([{outline: "2px solid var(--blue)"}, {outline: "2px solid transparent"}], {duration: 700});
    }
    return card;
  }));
  priorWorkerStatus = new Map(workers.map(worker => [worker.session, worker.status]));
  if (!workers.length) list.append(el("p", "No worker sessions yet.", "muted"));
}

function eventText(event) {
  if (event.kind === "claimed" && event.attempt > 1) return "Task reassigned";
  return activityLabels[event.kind] || event.kind;
}

function renderEvents() {
  node("events").replaceChildren(...[...liveEvents].reverse().map(event => {
    const row = el("li");
    row.dataset.seq = event.seq;
    row.dataset.kind = event.kind;
    const worker = event.worker_name ? " · " + workerLabel(event.worker_session, event.worker_name) + " · attempt " + event.attempt : "";
    row.append(el("time", timeLabel(event.at)), el("span", eventText(event) + worker + " "),
      taskLink(event.task_id, taskNumber(event.task_id, 8)));
    if (event.detail) row.append(el("div", event.detail, "meta"));
    return row;
  }));
  if (!liveEvents.length) node("events").append(el("li", "No task events yet.", "muted"));
}

function reducedMotion() {
  return matchMedia("(prefers-reduced-motion: reduce)").matches;
}

function animateEvents(events, animate = true) {
  if (events.length) node("broker-activity").textContent = eventText(events.at(-1)) + " · " + taskNumber(events.at(-1).task_id);
  if (!animate || reducedMotion()) return;
  const overlay = node("flights");
  const origin = overlay.getBoundingClientRect();
  const broker = node("broker-node");
  const queue = node("queue-node");
  const workers = new Map([...node("workers").children].map(card => [card.dataset.session, card]));
  for (const [index, event] of events.slice(-12).entries()) {
    const worker = workers.get(event.worker_session) || broker;
    const paths = {
      submitted: [broker, queue], claimed: [queue, broker, worker],
      succeeded: [worker, broker], failed: [worker, broker],
      retry_scheduled: [broker, queue], lease_expired: [worker, broker]
    };
    const route = paths[event.kind];
    if (!route || new Set(route).size === 1) continue;
    const chip = el("span", taskNumber(event.task_id), "flight " + event.kind);
    chip.dataset.seq = event.seq;
    chip.dataset.kind = event.kind;
    overlay.append(chip);
    const frames = route.map(target => {
      const rect = target.getBoundingClientRect();
      return {transform: "translate(" + (rect.left + rect.width / 2 - origin.left) +
        "px," + (rect.top + rect.height * .33 - origin.top) + "px) translateX(-50%)"};
    });
    const animation = chip.animate(frames, {duration: 1350, delay: index * 80, easing: "ease-in-out", fill: "both"});
    animation.finished.then(() => chip.remove(), () => chip.remove());
  }
}

function resultSummary(task) {
  const result = task.result;
  if (task.handler === "sum_numbers") {
    const numbers = task.args.numbers.slice(0, 30).map(n => formatNumber.format(n));
    const more = task.args.numbers.length - numbers.length;
    const values = (numbers.join(", ") || "None") + (more ? " ? (" + more + " more in Raw JSON)" : "");
    return [["Numbers", values], ["Total", formatNumber.format(result.sum)]];
  }
  if (task.handler === "word_count") {
    const tokens = task.args.text.toLowerCase().match(/\S+/gu) || [];
    return [["Total words", formatNumber.format(result.words)], ["Unique words", formatNumber.format(new Set(tokens).size)],
      ["Characters", formatNumber.format(result.characters)]];
  }
  if (task.handler === "count_primes") {
    return [["Range", "1–" + formatNumber.format(result.limit)],
      ["Prime numbers found", formatNumber.format(result.prime_count)]];
  }
  if (result && typeof result === "object" && !Array.isArray(result)) {
    return Object.entries(result).map(([key, value]) => [key, typeof value === "object" ? JSON.stringify(value) : String(value)]);
  }
  return [["Result", typeof result === "object" ? JSON.stringify(result) : String(result)]];
}

function rawDetails(task) {
  const details = el("details", null, "debug");
  details.append(el("summary", "Raw JSON"), el("pre", JSON.stringify({args: task.args, result: task.result}, null, 2)));
  return details;
}

function taskBody(task, now) {
  const body = el("div");
  const attempt = task.history.at(-1);
  const name = attempt ? workerLabel(attempt.session, attempt.worker_name) + (task.state === "retry_wait" ? " (last attempt)" : "") : "Unassigned";
  const data = props([["Worker", name], ["Execution time", elapsedLabel(taskDuration(task, now))],
    ["Attempts", task.attempts + " / " + task.max_attempts]]);
  if (attempt) data.children[1].title = attempt.worker_name;
  data.children[3].dataset.duration = task.id;
  body.append(el("span", task.id, "task-id"), data);
  if (task.state === "succeeded") {
    const result = el("section", null, "formatted-result");
    result.append(props(resultSummary(task)));
    body.append(result, rawDetails(task));
  } else if (task.state === "running") {
    body.append(processingLabel());
  } else if (task.state === "retry_wait") {
    body.append(el("p", "Eligible to retry at " + timeLabel(task.ready_at), "meta"));
  } else if (task.state === "queued") {
    body.append(el("p", "Waiting for an available worker.", "meta"));
  }
  if (task.error) body.append(el("p", task.error, "error"));
  return body;
}

function renderBatch(batch) {
  const grid = node("batch-results");
  if (!batch) {
    if (resultNodes.size) grid.replaceChildren();
    resultNodes.clear();
    node("batch-description").textContent = "Start a batch to follow each task here.";
    node("batch-time").textContent = node("batch-throughput").textContent = "—";
    return;
  }
  const finished = batch.tasks.filter(task => terminal.has(task.state));
  const starts = batch.tasks.flatMap(task => task.history.map(attempt => attempt.started));
  const elapsed = starts.length ? Math.max(0, (finished.length === batch.tasks.length ?
    Math.max(...finished.map(task => task.updated)) : batch.server_time) - Math.min(...starts)) : null;
  node("batch-description").textContent = finished.length + " / " + batch.tasks.length + " finished · Batch " + batch.id.slice(0, 8);
  node("batch-time").textContent = elapsedLabel(elapsed);
  node("batch-throughput").textContent = elapsed == null ? "—" : (elapsed > 0 ? finished.length / elapsed : 0).toFixed(2) + " tasks/s";
  for (const [id, entry] of resultNodes) {
    if (!batch.tasks.some(task => task.id === id)) {
      entry.card.remove();
      resultNodes.delete(id);
    }
  }
  for (const task of batch.tasks) {
    const key = [task.state, task.updated, task.attempts].join();
    const entry = resultNodes.get(task.id);
    if (entry?.key === key) {
      entry.card.querySelector("[data-duration]").textContent = elapsedLabel(taskDuration(task, batch.server_time));
      continue;
    }
    const card = el("article", null, "result-card " + task.state);
    card.dataset.taskId = task.id;
    card.dataset.state = task.state;
    const header = el("header");
    header.append(el("h3", taskTitle(task.handler, task.id)), badge(task.state));
    card.append(header, taskBody(task, batch.server_time));
    resultNodes.set(task.id, {key, card});
    if (entry) entry.card.replaceWith(card);
    else grid.append(card);
  }
}

function renderDetail(task, now) {
  const key = [task.id, task.state, task.updated, task.attempts].join();
  if (key === detailKey) {
    node("detail-body").querySelector("[data-duration]").textContent = elapsedLabel(taskDuration(task, now));
    return;
  }
  detailKey = key;
  node("detail-title").textContent = taskTitle(task.handler, task.id);
  node("detail-state").replaceChildren(badge(task.state));
  const body = taskBody(task, now);
  body.append(el("h3", "Attempt history"));
  for (const attempt of task.history) {
    body.append(el("p", "Attempt " + attempt.number + " · " + workerLabel(attempt.session, attempt.worker_name) + " · " +
      (attempt.outcome || "in progress") + " · " + timeLabel(attempt.started), "attempt"));
    if (attempt.error) body.append(el("p", attempt.error, "meta"));
  }
  node("detail-body").replaceChildren(body);
}

function renderTasks(rows) {
  const key = JSON.stringify([page, rows]);
  if (tableKey === key) return;
  tableKey = key;
  node("page-number").textContent = "Page " + (page + 1);
  node("previous").disabled = page === 0;
  node("next").disabled = rows.length <= pageSize;
  const table = node("tasks");
  table.replaceChildren(...rows.slice(0, pageSize).map(task => {
    const row = el("tr");
    const identity = el("td");
    identity.append(taskLink(task.id, taskTitle(task.handler, task.id, 8)));
    const state = el("td");
    state.append(badge(task.state));
    row.append(identity, state, el("td", task.attempts + " / " + task.max_attempts), el("td", timeLabel(task.submitted)));
    return row;
  }));
  if (!rows.length) {
    const row = el("tr");
    const empty = el("td", "No tasks on this page.");
    empty.colSpan = 4;
    row.append(empty);
    table.append(row);
  }
}

node("previous").addEventListener("click", () => { page -= 1; refresh(); });
node("next").addEventListener("click", () => { page += 1; refresh(); });
node("clear-worker-filter").addEventListener("click", () => showWorkerResults(null));
node("close-detail").addEventListener("click", () => { selected = null; node("task-detail").hidden = true; });

async function refresh() {
  if (refreshing) {
    refreshAgain = true;
    return;
  }
  refreshing = true;
  const shownBatch = batchId;
  const shownTask = selected;
  const shownPage = page;
  const shownWorker = workerFilter;
  const workerQuery = shownWorker ? "&worker_session=" + shownWorker.session : "";
  try {
    if (!config) {
      const settings = await api("/api/config");
      if (!Number.isInteger(settings.max_batch_tasks)) {
        connection(false, true);
        return;
      }
      config = settings;
      populateTaskTypes(settings.task_types);
      if (requestKey) showMessage("batch-message", "Retry submission to recover the last unconfirmed batch.");
    }
    const [overview, rows, batch, detail, events] = await Promise.all([
      api("/api/overview"), api("/api/tasks?limit=" + (pageSize + 1) + "&offset=" + shownPage * pageSize + workerQuery),
      shownBatch ? optional("/api/batches/" + shownBatch) : null,
      shownTask ? optional("/api/tasks/" + shownTask) : null,
      eventCursor == null ? null : api("/api/events?after=" + eventCursor)
    ]);
    if (batch) numberTasks(batch.tasks.map(task => task.id));
    numberWorkers(overview.workers);
    connection(true);
    updateTotals(overview);
    if (events === null || (overview.events[0] && overview.events[0].seq < eventCursor)) {
      liveEvents = [...overview.events].reverse();
      eventCursor = liveEvents.at(-1)?.seq ?? 0;
      animateEvents(liveEvents.slice(-1), false);
      renderEvents();
    } else if (events.length) {
      eventCursor = events.at(-1).seq;
      liveEvents = [...liveEvents, ...events].slice(-50);
      animateEvents(events);
      renderEvents();
    }
    if (shownPage === page && shownWorker === workerFilter) renderTasks(rows);
    if (shownBatch === batchId) renderBatch(batch);
    if (shownTask && shownTask === selected) {
      if (detail) renderDetail(detail, overview.server_time);
      else node("detail-body").textContent = "This task is unavailable.";
    }
  } catch {
    connection(false);
  } finally {
    refreshing = false;
    if (refreshAgain) {
      refreshAgain = false;
      refresh();
    }
  }
}

populateTaskTypes();
renderDrafts();
if (location.port === "8002" && localOrigin(8001) && window.opener &&
    new URLSearchParams(location.search).get("move-drafts") === "1") {
  window.opener.postMessage({type: "taskqueue-ready"}, localOrigin(8001));
}
refresh();
setInterval(() => { if (!refreshing) refresh(); }, 650);

