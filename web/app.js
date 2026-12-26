/* L1 任务中心最小监控页（纯原生 JavaScript，无外部依赖）。 */
(function () {
  'use strict';

  const RECONNECT_DELAY_MS = 1500;
  const SNAPSHOT_THROTTLE_MS = 250;
  const SSE_IDLE_TIMEOUT_MS = 20000;
  const ERROR_SUMMARY_LENGTH = 50;

  const STATUS_LABELS = {
    pending: '排队待办',
    running: '执行中',
    retrying: '重试中',
    succeeded: '已办成',
    dead_letter: '死信隔离',
    cancelled: '已取消',
  };

  const ATTEMPT_STATUS_LABELS = {
    running: '执行中',
    succeeded: '已成功',
    failed_retryable: '可重试失败',
    failed_permanent: '永久失败',
    timed_out: '已超时',
    cancelled: '已取消',
  };

  const ERROR_KIND_LABELS = {
    retryable: '可重试错误',
    permanent: '永久错误',
    timeout: '超时错误',
  };

  const state = {
    lastSeq: 0,
    tasks: [],
    detailMap: new Map(),
    selectedTaskId: null,
    streamController: null,
    activeReader: null,
    snapshotRunning: null,
    snapshotAgain: false,
    refreshTimer: null,
    stopped: false,
  };

  const elements = {
    connectionStatus: document.getElementById('connection-status'),
    statTotal: document.getElementById('stat-total'),
    statPendingRunning: document.getElementById('stat-pending-running'),
    statRetrying: document.getElementById('stat-retrying'),
    statSucceeded: document.getElementById('stat-succeeded'),
    statDeadLetter: document.getElementById('stat-dead-letter'),
    statCancelled: document.getElementById('stat-cancelled'),
    statSuccessRate: document.getElementById('stat-success-rate'),
    attemptsSummary: document.getElementById('attempts-summary'),
    snapshotTime: document.getElementById('snapshot-time'),
    createForm: document.getElementById('create-task-form'),
    handlerSelect: document.getElementById('handler-select'),
    prioritySelect: document.getElementById('priority-select'),
    maxAttemptsInput: document.getElementById('max-attempts-input'),
    createButton: document.getElementById('create-task-btn'),
    payloadPreview: document.getElementById('payload-preview'),
    actionMessage: document.getElementById('action-message'),
    taskTable: document.getElementById('task-table'),
    taskTbody: document.getElementById('task-tbody'),
    refreshButton: document.getElementById('refresh-btn'),
    taskDetail: document.getElementById('task-detail'),
  };

  // 转义工具：本页面优先使用 textContent 渲染动态内容，避免任何 XSS 拼接。
  function escapeHtml(value) {
    return String(value == null ? '' : value)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function createElement(tagName, className, text) {
    const node = document.createElement(tagName);
    if (className) node.className = className;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }

  function setConnectionStatus(kind, label) {
    const textMap = {
      connecting: '正在连接…',
      connected: '实时已连接',
      reconnecting: '重连中…',
      disconnected: '已断开',
    };
    elements.connectionStatus.className = 'connection-badge ' + kind;
    elements.connectionStatus.textContent = label || textMap[kind] || '正在连接…';
  }

  function showActionMessage(message, type) {
    elements.actionMessage.textContent = String(message || '');
    elements.actionMessage.className = 'action-message' + (type ? ' ' + type : '');
  }

  function formatTime(ms) {
    if (ms === null || ms === undefined || ms === '') return '—';
    const date = new Date(Number(ms));
    if (Number.isNaN(date.getTime())) return String(ms);
    return date.toLocaleString('zh-CN', { hour12: false });
  }

  function formatDuration(startMs, finishMs) {
    if (!startMs || !finishMs) return '—';
    return Math.max(0, Number(finishMs) - Number(startMs)) + ' ms';
  }

  function truncateText(text, maxLength) {
    const value = String(text || '');
    if (value.length <= maxLength) return value;
    return value.slice(0, Math.max(1, maxLength - 1)) + '…';
  }

  function buildPayload(handler) {
    switch (handler) {
      case 'builtin_ok':
        return { demo: true };
      case 'flaky':
        return { fail_times: 2 };
      case 'always_fail':
        return {};
      case 'permanent_fail':
        return {};
      case 'slow':
        return { sleep_ms: 3000 };
      default:
        return {};
    }
  }

  function updatePayloadPreview() {
    elements.payloadPreview.textContent = JSON.stringify(buildPayload(elements.handlerSelect.value));
  }

  async function fetchJson(url, options) {
    const requestOptions = Object.assign({ cache: 'no-store' }, options || {});
    const response = await fetch(url, requestOptions);
    const rawText = await response.text();
    let data = null;
    if (rawText) {
      try {
        data = JSON.parse(rawText);
      } catch (_err) {
        data = null;
      }
    }
    if (!response.ok) {
      const serverMessage = data && data.error && data.error.message;
      const error = new Error(serverMessage || '请求失败（HTTP ' + response.status + '）');
      error.status = response.status;
      error.code = data && data.error ? data.error.code : null;
      throw error;
    }
    return data;
  }

  function refreshSnapshot() {
    // 合并并发快照请求，任意时刻最多一轮数据库快照拉取；期间有新请求则结束后再补拉一轮。
    if (state.snapshotRunning) {
      state.snapshotAgain = true;
      return state.snapshotRunning;
    }
    state.snapshotRunning = (async () => {
      do {
        state.snapshotAgain = false;
        await fetchAndRenderSnapshot();
      } while (state.snapshotAgain && !state.stopped);
    })().finally(() => {
      state.snapshotRunning = null;
    });
    return state.snapshotRunning;
  }

  async function fetchAndRenderSnapshot() {
    const results = await Promise.all([
      fetchJson('/api/v1/stats'),
      fetchJson('/api/v1/tasks?limit=100'),
    ]);
    const stats = results[0] || {};
    const list = results[1] || {};
    const items = Array.isArray(list.items) ? list.items.slice() : [];

    // 后端列表按创建时间正序返回；页面把新任务排在前面展示。
    items.sort((a, b) => {
      const diff = Number(b.created_at_ms) - Number(a.created_at_ms);
      if (diff !== 0) return diff;
      return String(b.id).localeCompare(String(a.id));
    });

    // 并发拉取当前可见任务的详情，用于填充 last_error 与尝试记录。
    const detailEntries = await Promise.all(
      items.map(async (task) => {
        try {
          const detail = await fetchJson('/api/v1/tasks/' + encodeURIComponent(task.id));
          return [task.id, detail];
        } catch (_err) {
          return [task.id, null];
        }
      })
    );

    if (state.stopped) return;

    const nextDetailMap = new Map();
    for (const entry of detailEntries) {
      if (entry[1]) nextDetailMap.set(entry[0], entry[1]);
    }

    // 若当前选中的任务不在本页列表内，单独补拉它的最新详情。
    if (state.selectedTaskId && !nextDetailMap.has(state.selectedTaskId)) {
      try {
        const selectedDetail = await fetchJson(
          '/api/v1/tasks/' + encodeURIComponent(state.selectedTaskId)
        );
        nextDetailMap.set(state.selectedTaskId, selectedDetail);
      } catch (_err) {
        if (state.detailMap.has(state.selectedTaskId)) {
          nextDetailMap.set(state.selectedTaskId, state.detailMap.get(state.selectedTaskId));
        }
      }
    }

    if (state.stopped) return;

    state.tasks = items;
    state.detailMap = nextDetailMap;

    // 快照先于增量订阅：记录当前数据库快照对应的事件位点，SSE 从其后继续推送。
    const lastEventSeq = Number(stats.last_event_seq);
    if (Number.isFinite(lastEventSeq) && lastEventSeq >= 0) {
      state.lastSeq = Math.max(state.lastSeq, lastEventSeq);
    }

    if (!state.selectedTaskId && items.length > 0) {
      state.selectedTaskId = items[0].id;
    }

    renderStats(stats);
    renderTaskRows();
    renderTaskDetail();

    const nowText = formatTime(Date.now());
    elements.snapshotTime.textContent = '最近数据库快照：' + nowText + ' · 事件位点 ' + state.lastSeq;
  }

  function renderStats(stats) {
    const byStatus = stats.tasks_by_status || {};
    const pending = Number(byStatus.pending) || 0;
    const running = Number(byStatus.running) || 0;

    elements.statTotal.textContent = String(stats.tasks_total != null ? stats.tasks_total : 0);
    elements.statPendingRunning.textContent = pending + ' / ' + running;
    elements.statPendingRunning.title = '排队待办 ' + pending + '，正在执行 ' + running;
    elements.statRetrying.textContent = String(byStatus.retrying || 0);
    elements.statSucceeded.textContent = String(byStatus.succeeded || 0);
    elements.statDeadLetter.textContent = String(byStatus.dead_letter || 0);
    elements.statCancelled.textContent = String(byStatus.cancelled || 0);

    if (stats.success_rate_settled === null || stats.success_rate_settled === undefined) {
      elements.statSuccessRate.textContent = '—';
    } else {
      elements.statSuccessRate.textContent = (Number(stats.success_rate_settled) * 100).toFixed(1) + '%';
    }

    elements.attemptsSummary.textContent =
      '尝试总数 ' + (stats.attempts_total || 0) +
      ' · 成功 ' + (stats.attempts_succeeded || 0) +
      ' · 失败 ' + (stats.attempts_failed || 0) +
      ' · 执行中 ' + (stats.attempts_running || 0);
  }

  function buildActionButton(className, taskId, label) {
    const button = createElement('button', className, label);
    button.type = 'button';
    button.dataset.taskId = taskId;
    return button;
  }

  function renderTaskRows() {
    const fragment = document.createDocumentFragment();

    if (state.tasks.length === 0) {
      const emptyTr = createElement('tr', 'empty-row');
      const td = createElement('td', null, '暂无任务，点击上方「创建演示任务」开始演示。');
      td.colSpan = 7;
      emptyTr.appendChild(td);
      fragment.appendChild(emptyTr);
      elements.taskTbody.replaceChildren(fragment);
      return;
    }

    for (const listedTask of state.tasks) {
      const detail = state.detailMap.get(listedTask.id);
      // 详情接口返回完整任务字段且拉取时间更晚，优先用详情中的状态与尝试计数。
      const task = detail || listedTask;
      const status = String(task.status || 'pending');

      const tr = createElement(
        'tr',
        'task-row' + (task.id === state.selectedTaskId ? ' selected' : '')
      );
      tr.dataset.taskId = task.id;
      tr.id = 'row-' + task.id;

      // 1. 任务名称 + 小号灰色幂等键
      const nameTd = document.createElement('td');
      nameTd.appendChild(createElement('div', 'task-name', task.name || '未命名任务'));
      const keySpan = createElement('span', 'idempotency-key', '幂等键：' + (task.idempotency_key || '—'));
      nameTd.appendChild(keySpan);
      nameTd.title = '任务编号：' + task.id;
      tr.appendChild(nameTd);

      // 2. Handler
      const handlerTd = document.createElement('td');
      handlerTd.appendChild(createElement('span', 'handler-tag', task.handler || '—'));
      tr.appendChild(handlerTd);

      // 3. 状态徽章
      const statusTd = document.createElement('td');
      statusTd.dataset.role = 'status';
      const knownStatus = Object.prototype.hasOwnProperty.call(STATUS_LABELS, status);
      const badgeClass = knownStatus ? 'status-' + status : 'status-pending';
      statusTd.appendChild(createElement('span', 'status-badge ' + badgeClass, STATUS_LABELS[status] || status));
      tr.appendChild(statusTd);

      // 4. 优先级
      const priorityTd = createElement('td', null, task.priority != null ? task.priority : '—');
      tr.appendChild(priorityTd);

      // 5. 尝试次数 attempts_used / max_attempts
      const attemptsTd = document.createElement('td');
      attemptsTd.dataset.role = 'attempts';
      attemptsTd.appendChild(
        createElement('span', 'attempts-value', (task.attempts_used || 0) + ' / ' + (task.max_attempts || 0))
      );
      tr.appendChild(attemptsTd);

      // 6. 最近错误摘要（截断显示，完整内容放 title）
      const errorTd = document.createElement('td');
      errorTd.dataset.role = 'error';
      const lastError = detail && detail.last_error ? detail.last_error : null;
      if (lastError && lastError.error_message) {
        const fullMessage = String(lastError.error_message);
        const kind = lastError.error_kind ? String(lastError.error_kind) : '';
        errorTd.title = (kind ? '错误类型：' + (ERROR_KIND_LABELS[kind] || kind) + '\n' : '') + fullMessage;
        errorTd.appendChild(createElement('span', 'error-text', truncateText(fullMessage, ERROR_SUMMARY_LENGTH)));
      } else {
        errorTd.appendChild(createElement('span', 'muted', '—'));
      }
      tr.appendChild(errorTd);

      // 7. 操作按钮：按状态精确控制是否展示重投与取消
      const actionsTd = document.createElement('td');
      const actionsWrap = createElement('div', 'row-actions');
      if (status === 'dead_letter') {
        actionsWrap.appendChild(buildActionButton('redrive-btn', task.id, '人工重投'));
      }
      if (status === 'pending' || status === 'retrying' || status === 'running') {
        actionsWrap.appendChild(buildActionButton('cancel-btn', task.id, '取消'));
      }
      actionsWrap.appendChild(buildActionButton('detail-btn', task.id, '详情'));
      actionsTd.appendChild(actionsWrap);
      tr.appendChild(actionsTd);

      fragment.appendChild(tr);
    }

    elements.taskTbody.replaceChildren(fragment);
  }

  function selectTask(taskId) {
    state.selectedTaskId = taskId;
    const rows = elements.taskTbody.querySelectorAll('tr[data-task-id]');
    rows.forEach((row) => {
      row.classList.toggle('selected', row.dataset.taskId === taskId);
    });

    if (state.detailMap.has(taskId)) {
      renderTaskDetail();
      return;
    }

    fetchJson('/api/v1/tasks/' + encodeURIComponent(taskId))
      .then((detail) => {
        if (state.selectedTaskId === taskId) {
          state.detailMap.set(taskId, detail);
          renderTaskDetail();
        }
      })
      .catch((err) => showActionMessage(err.message, 'error'));
  }

  function appendDetailItem(container, label, valueNode) {
    const item = createElement('div', 'detail-item');
    item.appendChild(createElement('span', 'label', label));
    if (valueNode instanceof Node) {
      const valueWrap = createElement('div', 'value');
      valueWrap.appendChild(valueNode);
      item.appendChild(valueWrap);
    } else {
      item.appendChild(createElement('div', 'value', valueNode));
    }
    container.appendChild(item);
  }

  function renderTaskDetail() {
    const container = elements.taskDetail;
    const detail = state.selectedTaskId ? state.detailMap.get(state.selectedTaskId) : null;

    if (!detail) {
      container.replaceChildren(
        createElement('p', 'empty-hint', '点击任务行或「详情」按钮查看每次尝试的记录。')
      );
      return;
    }

    const body = createElement('div', 'detail-body');
    const summary = createElement('div', 'detail-summary');

    appendDetailItem(summary, '任务名称', detail.name || '—');
    appendDetailItem(summary, '任务编号', detail.id);

    const statusBadge = createElement(
      'span',
      'status-badge status-' + detail.status,
      STATUS_LABELS[detail.status] || detail.status
    );
    appendDetailItem(summary, '当前状态', statusBadge);

    appendDetailItem(summary, 'Handler', detail.handler || '—');
    appendDetailItem(summary, '优先级', String(detail.priority));
    appendDetailItem(
      summary,
      '尝试次数（已用 / 上限）',
      (detail.attempts_used || 0) + ' / ' + (detail.max_attempts || 0)
    );
    appendDetailItem(summary, '幂等键', detail.idempotency_key || '—');
    appendDetailItem(summary, '创建时间', formatTime(detail.created_at_ms));
    appendDetailItem(summary, '更新时间', formatTime(detail.updated_at_ms));
    appendDetailItem(summary, '完成时间', formatTime(detail.finished_at_ms));

    if (detail.last_error && detail.last_error.error_message) {
      appendDetailItem(
        summary,
        '最近错误',
        String(detail.last_error.error_message)
      );
    }

    body.appendChild(summary);

    body.appendChild(createElement('h3', 'detail-subhead', '提交参数（payload）'));
    let payloadText = '';
    try {
      payloadText = JSON.stringify(detail.payload === undefined ? null : detail.payload, null, 2);
    } catch (_err) {
      payloadText = String(detail.payload);
    }
    body.appendChild(createElement('pre', 'payload-block', payloadText));

    const attempts = Array.isArray(detail.attempts) ? detail.attempts : [];
    body.appendChild(
      createElement('h3', 'detail-subhead', '尝试历史（共 ' + attempts.length + ' 次记录）')
    );

    if (attempts.length === 0) {
      body.appendChild(createElement('p', 'empty-hint', '尚未产生尝试记录，任务可能仍在排队或等待退避。'));
      container.replaceChildren(body);
      return;
    }

    const tableWrap = createElement('div', 'attempts-table');
    const table = document.createElement('table');
    const thead = document.createElement('thead');
    const headTr = document.createElement('tr');
    ['尝试序号', '状态（status）', 'Worker', '开始时间', '耗时', '错误信息'].forEach((title) => {
      headTr.appendChild(createElement('th', null, title));
    });
    thead.appendChild(headTr);
    table.appendChild(thead);

    const tbody = document.createElement('tbody');
    attempts.forEach((attempt) => {
      const tr = document.createElement('tr');

      tr.appendChild(createElement('td', 'attempt-no', '#' + attempt.attempt_no));

      const statusTd = document.createElement('td');
      const badgeClassMap = {
        running: 'status-running',
        succeeded: 'status-succeeded',
        failed_retryable: 'status-retrying',
        failed_permanent: 'status-dead_letter',
        timed_out: 'status-dead_letter',
        cancelled: 'status-cancelled',
      };
      statusTd.appendChild(
        createElement(
          'span',
          'status-badge ' + (badgeClassMap[attempt.status] || 'status-pending'),
          ATTEMPT_STATUS_LABELS[attempt.status] || attempt.status
        )
      );
      statusTd.appendChild(createElement('span', 'idempotency-key', String(attempt.status || '')));
      tr.appendChild(statusTd);

      tr.appendChild(createElement('td', null, attempt.worker_id || '—'));
      tr.appendChild(createElement('td', null, formatTime(attempt.started_at_ms)));
      tr.appendChild(
        createElement('td', null, formatDuration(attempt.started_at_ms, attempt.finished_at_ms))
      );

      const errorTd = document.createElement('td');
      if (attempt.error_message) {
        errorTd.appendChild(createElement('div', 'attempt-error', attempt.error_message));
        if (attempt.error_kind) {
          errorTd.appendChild(
            createElement(
              'div',
              'error-kind',
              '类型：' + (ERROR_KIND_LABELS[attempt.error_kind] || attempt.error_kind)
            )
          );
        }
      } else {
        errorTd.appendChild(createElement('span', 'muted', '—'));
      }
      tr.appendChild(errorTd);

      tbody.appendChild(tr);
    });

    table.appendChild(tbody);
    tableWrap.appendChild(table);
    body.appendChild(tableWrap);
    container.replaceChildren(body);
  }

  async function refreshSnapshotQuietly() {
    try {
      await refreshSnapshot();
    } catch (err) {
      elements.snapshotTime.textContent = '数据库快照刷新失败：' + err.message;
    }
  }

  async function handleCreateTask(event) {
    event.preventDefault();
    const handler = elements.handlerSelect.value;
    const priority = Number.parseInt(elements.prioritySelect.value, 10);
    const maxAttempts = Number.parseInt(elements.maxAttemptsInput.value, 10);

    if (!Number.isInteger(priority) || priority < 0 || priority > 9) {
      showActionMessage('优先级必须是 0 到 9 之间的整数。', 'error');
      return;
    }
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 10) {
      showActionMessage('最大尝试次数必须是 1 到 10 之间的整数。', 'error');
      return;
    }

    const idempotencyKey =
      typeof crypto !== 'undefined' && crypto.randomUUID
        ? crypto.randomUUID()
        : 'key-' + Date.now() + '-' + Math.random().toString(36).slice(2);

    const requestBody = {
      name: '演示-' + handler,
      handler: handler,
      payload: buildPayload(handler),
      priority: priority,
      max_attempts: maxAttempts,
    };

    elements.createButton.disabled = true;
    elements.createButton.textContent = '创建中…';
    try {
      const createdTask = await fetchJson('/api/v1/tasks', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': idempotencyKey,
        },
        body: JSON.stringify(requestBody),
      });
      if (createdTask && createdTask.id) state.selectedTaskId = createdTask.id;
      const replayNote = createdTask && createdTask.created === false ? '（幂等重放）' : '';
      showActionMessage('已创建任务，Worker 正在执行…' + replayNote, 'success');
      await refreshSnapshotQuietly();
    } catch (err) {
      showActionMessage(err.message || '创建演示任务失败', 'error');
    } finally {
      elements.createButton.disabled = false;
      elements.createButton.textContent = '创建演示任务';
    }
  }

  async function handleRedrive(taskId, button) {
    if (button) button.disabled = true;
    state.selectedTaskId = taskId;
    try {
      await fetchJson('/api/v1/tasks/' + encodeURIComponent(taskId) + '/redrive', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ extra_attempts: 1, actor: 'monitor-page' }),
      });
      showActionMessage('已重投，追加 1 次预算', 'success');
    } catch (err) {
      showActionMessage(err.message || '人工重投失败', 'error');
    } finally {
      if (button && button.isConnected) button.disabled = false;
      await refreshSnapshotQuietly();
    }
  }

  async function handleCancel(taskId, button) {
    if (button) button.disabled = true;
    state.selectedTaskId = taskId;
    try {
      await fetchJson('/api/v1/tasks/' + encodeURIComponent(taskId) + '/cancel', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ actor: 'monitor-page', reason: '页面手动取消' }),
      });
      showActionMessage('已取消任务（若正在执行，旧尝试结果不会覆盖取消状态）', 'success');
    } catch (err) {
      showActionMessage(err.message || '取消任务失败', 'error');
    } finally {
      if (button && button.isConnected) button.disabled = false;
      await refreshSnapshotQuietly();
    }
  }

  function scheduleSnapshotRefresh() {
    if (state.refreshTimer !== null || state.stopped) return;
    state.refreshTimer = window.setTimeout(() => {
      state.refreshTimer = null;
      if (state.stopped) return;
      refreshSnapshotQuietly();
    }, SNAPSHOT_THROTTLE_MS);
  }

  function handleSseFrame(rawFrame) {
    const lines = rawFrame.split('\n');
    let idValue = '';
    let hasField = false;

    for (const line of lines) {
      // 以冒号开头的行是 SSE 注释心跳，不触发快照刷新。
      if (!line || line.startsWith(':')) continue;
      hasField = true;
      const colonIndex = line.indexOf(':');
      const field = colonIndex === -1 ? line : line.slice(0, colonIndex);
      if (field === 'id') {
        idValue = colonIndex === -1 ? '' : line.slice(colonIndex + 1).replace(/^ /, '');
      }
    }

    if (!hasField) return;

    const seq = Number(idValue);
    if (idValue !== '' && Number.isFinite(seq)) {
      state.lastSeq = Math.max(state.lastSeq, seq);
    }

    // SSE 事件只作为“有变更”的提醒，不直接修改表格数据；节流合并后重新拉数据库快照。
    scheduleSnapshotRefresh();
  }

  function readWithIdleTimeout(reader) {
    let timerId = null;
    const timeoutPromise = new Promise((_resolve, reject) => {
      timerId = window.setTimeout(() => {
        reject(new Error('长时间未收到事件流心跳，准备重连'));
      }, SSE_IDLE_TIMEOUT_MS);
    });
    return Promise.race([reader.read(), timeoutPromise]).finally(() => {
      if (timerId !== null) window.clearTimeout(timerId);
    });
  }

  async function consumeEventStream(body) {
    const reader = body.getReader();
    state.activeReader = reader;
    const decoder = new TextDecoder('utf-8');
    let buffer = '';

    try {
      while (!state.stopped) {
        const result = await readWithIdleTimeout(reader);
        if (result.done) break;

        buffer += decoder.decode(result.value, { stream: true });
        buffer = buffer.replace(/\r\n/g, '\n');

        let boundaryIndex;
        while ((boundaryIndex = buffer.indexOf('\n\n')) !== -1) {
          const frame = buffer.slice(0, boundaryIndex);
          buffer = buffer.slice(boundaryIndex + 2);
          handleSseFrame(frame);
        }

        if (buffer.length > 1024 * 1024) {
          throw new Error('事件流帧长度异常');
        }
      }
    } finally {
      try {
        await reader.cancel();
      } catch (_err) {
        // 流已被中断时忽略取消异常
      }
      try {
        reader.releaseLock();
      } catch (_err) {
        // 忽略释放锁异常
      }
      if (state.activeReader === reader) {
        state.activeReader = null;
      }
    }
  }

  function delay(ms) {
    return new Promise((resolve) => {
      window.setTimeout(resolve, ms);
    });
  }

  // 单一串行循环：任意时刻最多一个 SSE 订阅，杜绝重连叠加多个并发流。
  async function runEventStreamLoop() {
    let firstRound = true;

    while (!state.stopped) {
      if (!firstRound) {
        setConnectionStatus('reconnecting', '重连中…');
        await delay(RECONNECT_DELAY_MS);
        if (state.stopped) break;
      }
      firstRound = false;

      const controller = new AbortController();
      state.streamController = controller;

      try {
        // 每次（重）连前先拉数据库快照并更新 lastSeq 为最新 last_event_seq。
        await refreshSnapshot();
        if (state.stopped || controller.signal.aborted) continue;

        const streamUrl =
          '/api/v1/events/stream?after_seq=' + encodeURIComponent(state.lastSeq);
        const response = await fetch(streamUrl, {
          method: 'GET',
          headers: { Accept: 'text/event-stream' },
          cache: 'no-store',
          signal: controller.signal,
        });

        if (!response.ok || !response.body) {
          throw new Error('事件流连接失败（HTTP ' + response.status + '）');
        }

        setConnectionStatus('connected', '实时已连接');
        await consumeEventStream(response.body);

        if (!state.stopped) {
          throw new Error('事件流连接已结束');
        }
      } catch (err) {
        if (state.stopped) break;
        if (typeof navigator !== 'undefined' && navigator.onLine === false) {
          setConnectionStatus('disconnected', '已断开');
        } else {
          setConnectionStatus('reconnecting', '重连中…');
        }
      } finally {
        // 重连前主动取消旧流，确保不会残留旧 reader。
        controller.abort();
        if (state.streamController === controller) {
          state.streamController = null;
        }
      }
    }

    setConnectionStatus('disconnected', '已断开');
  }

  function stopEventStream() {
    state.stopped = true;
    if (state.refreshTimer !== null) {
      window.clearTimeout(state.refreshTimer);
      state.refreshTimer = null;
    }
    if (state.activeReader) {
      const reader = state.activeReader;
      state.activeReader = null;
      void reader.cancel().catch(() => {});
    }
    if (state.streamController) {
      state.streamController.abort();
      state.streamController = null;
    }
  }

  function bindEvents() {
    elements.createForm.addEventListener('submit', handleCreateTask);
    elements.handlerSelect.addEventListener('change', updatePayloadPreview);

    elements.refreshButton.addEventListener('click', async () => {
      elements.refreshButton.disabled = true;
      await refreshSnapshotQuietly();
      elements.refreshButton.disabled = false;
      showActionMessage('已手动刷新数据库快照。', 'info');
    });

    elements.taskTbody.addEventListener('click', (event) => {
      const target = event.target;
      if (!(target instanceof Element)) return;
      const row = target.closest('tr[data-task-id]');
      if (!row) return;

      const taskId = row.dataset.taskId;
      const button = target.closest('button');
      if (button) {
        if (button.classList.contains('redrive-btn')) {
          void handleRedrive(taskId, button);
          return;
        }
        if (button.classList.contains('cancel-btn')) {
          void handleCancel(taskId, button);
          return;
        }
      }
      selectTask(taskId);
    });

    window.addEventListener('offline', () => {
      setConnectionStatus('disconnected', '已断开');
    });

    window.addEventListener('online', () => {
      if (state.stopped) return;
      setConnectionStatus('reconnecting', '重连中…');
      // 唤醒当前订阅，由唯一循环统一走重连快照流程，不另起并发流。
      if (state.streamController) state.streamController.abort();
    });

    window.addEventListener('pagehide', stopEventStream);
    window.addEventListener('beforeunload', stopEventStream);
  }

  function init() {
    updatePayloadPreview();
    bindEvents();
    setConnectionStatus('connecting', '正在连接…');

    // 启动顺序：runEventStreamLoop 第一轮先 refreshSnapshot() 拉数据库快照，再建立 SSE 长连接。
    void runEventStreamLoop();
  }

  init();
})();
