const byID = (id) => document.getElementById(id);
const form = byID("producer");
const keyInput = byID("key");
const payloadInput = byID("payload");
const batchButton = byID("send-batch");
const forceButton = byID("force-fetch");
const clearButton = byID("clear-history");
const sentRows = byID("sent-rows");
const receivedRows = byID("received-rows");

const DEBOUNCE_WINDOW_MS = 1000;
const sent = [];
let fetchTimer = null;
let fetching = false;
let refreshQueued = false;
let fetchCount = 0;
let pokeCount = 0;
let sending = false;

function showStatus(id, text) {
  const status = byID(id);
  status.textContent = text;
  status.hidden = !text;
}

function renderRows(body, rows, emptyMessage) {
  if (rows.length) {
    body.replaceChildren(...rows);
    return;
  }
  const row = document.createElement("tr");
  const cell = row.insertCell();
  cell.colSpan = 4;
  cell.className = "empty";
  cell.textContent = emptyMessage;
  body.replaceChildren(row);
}

function makeRow(values) {
  const row = document.createElement("tr");
  for (const [value, className] of values) {
    const cell = row.insertCell();
    cell.className = className ?? "";
    if (value instanceof Node) {
      cell.append(value);
    } else {
      cell.textContent = value;
    }
  }
  return row;
}

function renderSent() {
  byID("sent-count").textContent = `${sent.length} sent`;
  clearButton.disabled = sent.length === 0;
  renderRows(sentRows, sent.map((message) => makeRow([
    [message.time, "mono subtle"],
    [message.key || "—", "mono message-key"],
    [message.payload, "payload"],
    [message.batch, "mono subtle"],
  ])), "Messages sent in this tab will appear here.");
}

function renderReceived(messages) {
  byID("received-count").textContent = `${messages.length} of 50 stored`;
  renderRows(receivedRows, messages.map((message) => {
    const position = document.createElement("span");
    position.className = "position mono";
    const partition = document.createElement("span");
    partition.className = `partition p${message.partition}`;
    partition.textContent = `P${message.partition}`;
    position.append(partition, `#${message.offset}`);
    return makeRow([
      [position, "subtle"],
      [message.key || "—", "mono message-key"],
      [message.payload, "payload"],
      [message.consumed_at, "mono subtle"],
    ]);
  }), "Waiting for messages from Kafka.");
}

async function send(count) {
  if (sending) return;
  const key = keyInput.value;
  const payload = payloadInput.value;
  if (count === 1 && !payload.trim()) {
    showStatus("producer-status", "Enter a message payload or send a sample batch.");
    payloadInput.focus();
    return;
  }

  const messages = Array.from({ length: count }, (_, i) => ({
    key,
    payload: count === 1 ? payload : `${payload.trim() ? payload : "Sample message"} (#${i + 1})`,
  }));
  sending = true;
  const submit = form.querySelector("button[type=submit]");
  submit.disabled = batchButton.disabled = true;
  showStatus("producer-status", "");
  try {
    const response = await fetch("/api/messages", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ messages }),
    });
    if (response.status !== 202) {
      throw new Error("Kafka did not confirm the send. Check the connection and try again.");
    }
    const time = new Date().toLocaleTimeString();
    const batch = count === 1 ? "single" : "batch(5)";
    for (const message of messages) {
      sent.unshift({ ...message, time, batch });
    }
    renderSent();
  } catch (error) {
    showStatus("producer-status", error.message);
  } finally {
    sending = false;
    submit.disabled = batchButton.disabled = false;
  }
}

function updateRefreshState() {
  byID("refresh-state").textContent = fetching ? "Fetching…" :
    fetchTimer !== null ? "Waiting 1.0s…" : "Idle";
}

async function refresh() {
  if (fetching) {
    refreshQueued = true;
    return;
  }

  fetching = true;
  byID("fetches").textContent = ++fetchCount;
  updateRefreshState();
  try {
    const response = await fetch("/api/messages");
    if (!response.ok) throw new Error("Could not load consumer memory.");
    const { messages } = await response.json();
    renderReceived(messages);
    showStatus("consumer-status", "");
  } catch {
    showStatus("consumer-status", "Could not load consumer memory. Try Force Fetch.");
  } finally {
    fetching = false;
    updateRefreshState();
    if (refreshQueued) {
      refreshQueued = false;
      refresh();
    }
  }
}

form.addEventListener("submit", (event) => {
  event.preventDefault();
  send(1);
});
batchButton.addEventListener("click", () => send(5));
clearButton.addEventListener("click", () => {
  sent.length = 0;
  renderSent();
});
forceButton.addEventListener("click", () => {
  clearTimeout(fetchTimer);
  fetchTimer = null;
  refresh();
});

renderSent();
renderReceived([]);

const stream = new EventSource("/api/events");
let initialFetch = false;
stream.addEventListener("open", () => {
  byID("connection").classList.add("connected");
  byID("connection-label").textContent = "SSE connected";
  initialFetch = true;
  refresh();
});
stream.addEventListener("error", () => {
  byID("connection").classList.remove("connected");
  byID("connection-label").textContent = "SSE disconnected";
  if (!initialFetch) {
    initialFetch = true;
    refresh();
  }
});
stream.addEventListener("poke", () => {
  byID("pokes").textContent = ++pokeCount;
  if (fetchTimer !== null) return;
  fetchTimer = setTimeout(() => {
    fetchTimer = null;
    refresh();
  }, DEBOUNCE_WINDOW_MS);
  updateRefreshState();
});
