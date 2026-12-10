(() => {
  const ACTIVE_STATUSES = ['pending', 'queued', 'generating', 'generated', 'sending'];
  const ALL_STATUSES = [...ACTIVE_STATUSES, 'sent', 'failed'];

  let selectedEventId = null;
  let pollTimer = null;

  const globalAlert = document.getElementById('globalAlert');
  const createEventForm = document.getElementById('createEventForm');
  const eventNameInput = document.getElementById('eventName');
  const eventDateInput = document.getElementById('eventDate');
  const createEventMsg = document.getElementById('createEventMsg');
  const eventsTableBody = document.getElementById('eventsTableBody');
  const eventsEmptyMsg = document.getElementById('eventsEmptyMsg');
  const selectedEventSection = document.getElementById('selectedEventSection');
  const selectedEventTitle = document.getElementById('selectedEventTitle');
  const selectedEventMeta = document.getElementById('selectedEventMeta');
  const refreshBtn = document.getElementById('refreshBtn');
  const dropZone = document.getElementById('dropZone');
  const csvFileInput = document.getElementById('csvFileInput');
  const uploadMsg = document.getElementById('uploadMsg');
  const rejectedWrap = document.getElementById('rejectedWrap');
  const rejectedTableBody = document.getElementById('rejectedTableBody');
  const progressBarFill = document.getElementById('progressBarFill');
  const progressSummary = document.getElementById('progressSummary');
  const countsTableBody = document.getElementById('countsTableBody');
  const retryFailedBtn = document.getElementById('retryFailedBtn');
  const retryMsg = document.getElementById('retryMsg');
  const failuresEmptyMsg = document.getElementById('failuresEmptyMsg');
  const failuresCountMsg = document.getElementById('failuresCountMsg');
  const failuresWrap = document.getElementById('failuresWrap');
  const failuresTableBody = document.getElementById('failuresTableBody');

  function showGlobalError(message) {
    globalAlert.textContent = message;
    globalAlert.classList.remove('hidden');
  }

  function clearGlobalError() {
    globalAlert.textContent = '';
    globalAlert.classList.add('hidden');
  }

  function setStatus(el, message, kind) {
    el.textContent = message;
    el.className = 'status-msg';
    if (kind === 'ok') el.classList.add('status-ok');
    if (kind === 'warn') el.classList.add('status-warn');
    if (kind === 'err') el.classList.add('status-err');
  }

  function clearChildren(el) {
    while (el.firstChild) {
      el.removeChild(el.firstChild);
    }
  }

  function appendCell(row, text, className = '') {
    const td = document.createElement('td');
    td.textContent = text;
    if (className) td.className = className;
    row.appendChild(td);
  }

  async function apiFetch(url, options = {}) {
    const headers = new Headers(options.headers || {});
    const method = (options.method || 'GET').toUpperCase();
    if (method !== 'GET' && method !== 'HEAD') {
      headers.set('X-CertQueue-Client', '1');
    }

    let response;
    try {
      response = await fetch(url, { ...options, headers });
    } catch {
      showGlobalError('Network error: could not reach the CertQueue server.');
      throw new Error('Network error');
    }

    if (response.status === 401) {
      showGlobalError('Authentication required or credentials expired (401). Please reload and sign in.');
      throw new Error('Unauthorized');
    }

    if (response.status === 429) {
      showGlobalError('Too many failed authentication attempts (429). Please wait and try again.');
      throw new Error('Too many requests');
    }

    clearGlobalError();

    let data = {};
    try {
      data = await response.json();
    } catch {
      data = {};
    }

    if (!response.ok) {
      throw new Error(data.error || `Request failed (${response.status})`);
    }
    return data;
  }

  function stopPolling() {
    if (pollTimer !== null) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function startPolling() {
    stopPolling();
    if (!selectedEventId) return;
    pollTimer = setInterval(() => {
      refreshSelectedEvent().catch(() => {});
    }, 2000);
  }

  function renderEventsList(events) {
    clearChildren(eventsTableBody);
    if (!events || events.length === 0) {
      eventsEmptyMsg.classList.remove('hidden');
      return;
    }
    eventsEmptyMsg.classList.add('hidden');

    for (const ev of events) {
      const tr = document.createElement('tr');
      appendCell(tr, String(ev.id));
      appendCell(tr, ev.name);
      appendCell(tr, ev.event_date, 'date-col');
      appendCell(tr, String(ev.total));
      appendCell(tr, String(ev.counts.sent));
      appendCell(tr, String(ev.counts.failed));

      const actionTd = document.createElement('td');
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'btn btn-secondary btn-small';
      btn.textContent = 'Open';
      btn.addEventListener('click', () => selectEvent(ev));
      actionTd.appendChild(btn);
      tr.appendChild(actionTd);

      eventsTableBody.appendChild(tr);
    }
  }

  function renderProgress(data) {
    const counts = data.counts || {};
    const total = data.total || 0;
    const terminal = (counts.sent || 0) + (counts.failed || 0);
    const active = ACTIVE_STATUSES.reduce((sum, s) => sum + (counts[s] || 0), 0);

    const pct = total > 0 ? Math.round((terminal / total) * 100) : 0;
    progressBarFill.style.width = `${pct}%`;
    progressSummary.textContent = `${terminal} of ${total} finished (${pct}%) — ${counts.sent || 0} sent, ${counts.failed || 0} failed, ${active} in progress.`;

    clearChildren(countsTableBody);
    for (const status of ALL_STATUSES) {
      const tr = document.createElement('tr');
      appendCell(tr, status);
      appendCell(tr, String(counts[status] || 0));
      countsTableBody.appendChild(tr);
    }

    if (active === 0) {
      stopPolling();
    }
  }

  function renderFailures(data) {
    const failures = data.failures || [];
    clearChildren(failuresTableBody);

    if (failures.length === 0) {
      failuresWrap.classList.add('hidden');
      failuresCountMsg.classList.add('hidden');
      failuresEmptyMsg.classList.remove('hidden');
      return;
    }

    failuresEmptyMsg.classList.add('hidden');
    failuresCountMsg.textContent = `Showing ${failures.length} of ${data.total ?? failures.length} failures`;
    failuresCountMsg.classList.remove('hidden');
    failuresWrap.classList.remove('hidden');
    for (const item of failures) {
      const tr = document.createElement('tr');
      appendCell(tr, String(item.id));
      appendCell(tr, item.name);
      appendCell(tr, item.email);
      appendCell(tr, item.error || 'Unknown error');
      failuresTableBody.appendChild(tr);
    }
  }

  async function loadEvents() {
    const data = await apiFetch('/events');
    renderEventsList(data.events);
  }

  async function refreshSelectedEvent() {
    if (!selectedEventId) return;
    const [progress, failures] = await Promise.all([
      apiFetch(`/events/${selectedEventId}/progress`),
      apiFetch(`/events/${selectedEventId}/failures?limit=50&offset=0`),
    ]);
    renderProgress(progress);
    renderFailures(failures);
  }

  async function selectEvent(ev) {
    selectedEventId = ev.id;
    selectedEventTitle.textContent = `Event #${ev.id}: ${ev.name}`;
    selectedEventMeta.textContent = `Date: ${ev.event_date}`;
    selectedEventSection.classList.remove('hidden');
    setStatus(uploadMsg, '', '');
    setStatus(retryMsg, '', '');
    rejectedWrap.classList.add('hidden');
    clearChildren(rejectedTableBody);

    try {
      await refreshSelectedEvent();
      startPolling();
    } catch {
      // Handled by apiFetch
    }
  }

  async function handleCsvUpload(file) {
    if (!selectedEventId || !file) return;
    const formData = new FormData();
    formData.append('file', file);

    setStatus(uploadMsg, 'Uploading and enqueuing...', '');
    rejectedWrap.classList.add('hidden');
    clearChildren(rejectedTableBody);

    try {
      const res = await apiFetch(`/events/${selectedEventId}/upload`, {
        method: 'POST',
        body: formData,
      });

      let msg = `Accepted ${res.accepted}, skipped existing ${res.skipped_existing}, rejected ${(res.rejected || []).length}, enqueued ${res.enqueued}.`;
      let kind = 'ok';
      if (res.enqueue_failed) {
        msg += ' Enqueue failed (Redis unavailable), but rows are saved in PostgreSQL and the recovery sweeper will pick them up.';
        kind = 'warn';
      }
      setStatus(uploadMsg, msg, kind);

      if (res.rejected && res.rejected.length > 0) {
        rejectedWrap.classList.remove('hidden');
        for (const row of res.rejected) {
          const tr = document.createElement('tr');
          appendCell(tr, String(row.row));
          appendCell(tr, row.email || '');
          appendCell(tr, row.reason || '');
          rejectedTableBody.appendChild(tr);
        }
      }

      await refreshSelectedEvent();
      await loadEvents();
      startPolling();
    } catch (err) {
      setStatus(uploadMsg, err.message, 'err');
    }
  }

  createEventForm.addEventListener('submit', async (e) => {
    e.preventDefault();
    setStatus(createEventMsg, 'Creating event...', '');
    try {
      const ev = await apiFetch('/events', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          name: eventNameInput.value,
          event_date: eventDateInput.value,
        }),
      });
      setStatus(createEventMsg, `Created event #${ev.id}: ${ev.name}`, 'ok');
      eventNameInput.value = '';
      await loadEvents();
      await selectEvent(ev);
    } catch (err) {
      setStatus(createEventMsg, err.message, 'err');
    }
  });

  refreshBtn.addEventListener('click', () => {
    refreshSelectedEvent().catch(() => {});
    loadEvents().catch(() => {});
  });

  dropZone.addEventListener('click', () => csvFileInput.click());
  dropZone.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' || e.key === ' ') {
      e.preventDefault();
      csvFileInput.click();
    }
  });
  dropZone.addEventListener('dragover', (e) => {
    e.preventDefault();
    dropZone.classList.add('drag-over');
  });
  dropZone.addEventListener('dragleave', () => {
    dropZone.classList.remove('drag-over');
  });
  dropZone.addEventListener('drop', (e) => {
    e.preventDefault();
    dropZone.classList.remove('drag-over');
    const file = e.dataTransfer?.files?.[0];
    if (file) handleCsvUpload(file);
  });
  csvFileInput.addEventListener('change', () => {
    const file = csvFileInput.files?.[0];
    if (file) handleCsvUpload(file);
    csvFileInput.value = '';
  });

  retryFailedBtn.addEventListener('click', async () => {
    if (!selectedEventId) return;
    setStatus(retryMsg, 'Retrying eligible failed certificates...', '');
    try {
      const res = await apiFetch(`/events/${selectedEventId}/retry-failed`, {
        method: 'POST',
      });
      let msg = `Reset ${res.reset}, enqueued ${res.enqueued}.`;
      let kind = 'ok';
      if (res.skipped_ineligible > 0) {
        msg += ` Skipped ${res.skipped_ineligible} ineligible (these cannot be retried, e.g. unsupported characters or rejected recipient).`;
        kind = 'warn';
      }
      if (res.enqueue_failed) {
        msg += ' Enqueue failed (Redis unavailable), but the reset rows are saved and the recovery sweeper will pick them up.';
        kind = 'warn';
      }
      setStatus(retryMsg, msg, kind);
      await refreshSelectedEvent();
      await loadEvents();
      startPolling();
    } catch (err) {
      setStatus(retryMsg, err.message, 'err');
    }
  });

  loadEvents().catch(() => {});
})();
