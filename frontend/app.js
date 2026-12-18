const state = {
  activeTab: "dashboard",
  dbTypes: [],
  connections: [],
  methods: [],
  pipelines: [],
  dwhTables: [],
  marts: [],
  martPresets: [],
  viewer: {
    schema: null,
    table: null,
    page: 1,
    pageSize: 25,
    sortBy: null,
    sortOrder: "asc",
    filterCol: "",
    filterOp: "eq",
    filterVal: "",
    columns: [],
  },
  refreshTimer: null,
};

function escapeHtml(value) {
  if (value === null || value === undefined) return "";
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function formatDate(iso) {
  if (!iso) return "—";
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? escapeHtml(iso) : d.toLocaleString("ru-RU");
}

function showToast(message, type = "info") {
  const container = document.getElementById("toast-container");
  const el = document.createElement("div");
  el.className = `toast ${type}`;
  el.textContent = message;
  container.appendChild(el);
  setTimeout(() => el.remove(), 4000);
}

async function apiRequest(url, options = {}) {
  const resp = await fetch(url, {
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
    ...options,
  });
  if (resp.status === 204) return null;
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    throw new Error(data.detail || `HTTP ${resp.status}`);
  }
  return data;
}

function statusBadge(status) {
  const safe = escapeHtml(status || "idle");
  const cls = ["completed", "failed", "running", "idle"].includes(safe) ? safe : "idle";
  return `<span class="badge badge-${cls}">${safe}</span>`;
}

// ---------- НАВИГАЦИЯ ----------
function switchTab(tabName) {
  state.activeTab = tabName;
  document.querySelectorAll(".nav-btn").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.tab === tabName);
  });
  document.querySelectorAll(".tab-panel").forEach((panel) => {
    panel.classList.toggle("active", panel.id === `tab-${tabName}`);
  });

  if (tabName === "dashboard") loadDashboard();
  if (tabName === "connections") loadConnections();
  if (tabName === "pipelines") {
    loadConnections();
    loadPipelines();
  }
  if (tabName === "viewer") loadDwhTables();
  if (tabName === "marts") {
  loadMartPresets();
  loadMarts();
  }
}

// ---------- 1. ДАШБОРД ----------
async function loadDashboard() {
  try {
    const [summary, pipelines] = await Promise.all([
      apiRequest("/api/data/summary"),
      apiRequest("/api/pipelines/"),
    ]);
    state.pipelines = pipelines;

    const kpis = [
      { label: "Коннекторы БД", value: summary.connections_count },
      { label: "Активные пайплайны", value: `${summary.pipelines_active} / ${summary.pipelines_total}` },
      { label: "Таблицы в DWH", value: summary.dwh_tables_count },
      { label: "Всего загружено строк", value: summary.total_rows_loaded },
      { label: "Успешных запусков", value: summary.runs_completed },
      { label: "Ошибок запусков", value: summary.runs_failed },
    ];

    document.getElementById("kpi-grid").innerHTML = kpis
      .map(
        (k) => `
      <div class="kpi-card">
        <div class="kpi-label">${escapeHtml(k.label)}</div>
        <div class="kpi-value">${escapeHtml(k.value)}</div>
      </div>`
      )
      .join("");

    const tbody = document.getElementById("dashboard-pipelines-body");
    if (!pipelines.length) {
      tbody.innerHTML = `<tr><td colspan="6" class="muted">Пайплайны ещё не созданы</td></tr>`;
      return;
    }

    tbody.innerHTML = pipelines
      .map(
        (p) => `
      <tr>
        <td>#${p.pipeline_id}</td>
        <td>
          <span class="badge badge-db">${escapeHtml(p.db_type_code)}</span>
          ${escapeHtml(p.connection_name)} → <span class="code-inline">${escapeHtml(p.source_name)}</span>
        </td>
        <td><span class="code-inline">${escapeHtml(p.target_schema)}.${escapeHtml(p.target_table)}</span></td>
        <td>${escapeHtml(p.method_code)}</td>
        <td>${statusBadge(p.last_status)}</td>
        <td>
          ${p.db_type_code === "csv"
            ? `<button class="btn btn-secondary btn-sm" onclick="switchTab('csv')">Загрузить CSV</button>`
            : `<button class="btn btn-primary btn-sm" onclick="runPipeline(${p.pipeline_id})">▶ Запустить</button>`}
        </td>
      </tr>`
      )
      .join("");
  } catch (err) {
    showToast(`Ошибка загрузки дашборда: ${err.message}`, "error");
  }
}

// ---------- 2. КОННЕКТОРЫ ----------
async function loadDbTypes() {
  const types = await apiRequest("/api/connections/db-types");
  state.dbTypes = types.filter((t) => t.code !== "csv");
  const select = document.getElementById("conn-db-type");
  select.innerHTML = state.dbTypes
    .map((t) => `<option value="${t.db_type_id}">${escapeHtml(t.display_name)}</option>`)
    .join("");
  if (state.dbTypes.length) {
    document.getElementById("conn-port").value = state.dbTypes[0].default_port || 5432;
  }
}

async function loadConnections() {
  try {
    const items = await apiRequest("/api/connections/");
    state.connections = items;

    const tbody = document.getElementById("connections-body");
    if (!items.length) {
      tbody.innerHTML = `<tr><td colspan="7" class="muted">Коннекторы не добавлены</td></tr>`;
    } else {
      tbody.innerHTML = items
        .map(
          (c) => `
        <tr>
          <td>#${c.connection_id}</td>
          <td><strong>${escapeHtml(c.name)}</strong><div class="muted">${escapeHtml(c.description || "")}</div></td>
          <td><span class="badge badge-db">${escapeHtml(c.db_type_code)}</span></td>
          <td><span class="code-inline">${escapeHtml(c.host)}:${escapeHtml(c.port)}</span></td>
          <td>${escapeHtml(c.database_name)}</td>
          <td>${escapeHtml(c.username)}</td>
          <td>
            <button class="btn btn-danger btn-sm" onclick="deleteConnection(${c.connection_id})">Удалить</button>
          </td>
        </tr>`
        )
        .join("");
    }

    // Обновляем список коннекторов в Мастере пайплайнов (только СУБД)
    const pipeConnSelect = document.getElementById("pipe-conn");
    const prevVal = pipeConnSelect.value;
    pipeConnSelect.innerHTML =
    `<option value="">— Выберите коннектор —</option>` +
    items
        .filter((c) => c.db_type_code !== "csv")
        .map(
        (c) =>
            `<option value="${c.connection_id}">[${escapeHtml(c.db_type_code)}] ${escapeHtml(c.name)} (${escapeHtml(c.database_name)})</option>`
        )
        .join("");
    if (prevVal) pipeConnSelect.value = prevVal;
  } catch (err) {
    showToast(`Ошибка загрузки коннекторов: ${err.message}`, "error");
  }
}

function readConnectionForm() {
  return {
    db_type_id: Number(document.getElementById("conn-db-type").value),
    name: document.getElementById("conn-name").value.trim(),
    description: document.getElementById("conn-desc").value.trim() || null,
    host: document.getElementById("conn-host").value.trim(),
    port: Number(document.getElementById("conn-port").value),
    database_name: document.getElementById("conn-db").value.trim(),
    username: document.getElementById("conn-user").value.trim(),
    password: document.getElementById("conn-password").value,
  };
}

async function testConnectionForm() {
  const payload = readConnectionForm();
  try {
    const res = await apiRequest("/api/connections/test", {
      method: "POST",
      body: JSON.stringify(payload),
    });
    showToast(res.message || "Подключение успешно установлено", "success");
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function submitConnectionForm(e) {
  e.preventDefault();
  const payload = readConnectionForm();
  try {
    await apiRequest("/api/connections/", {
      method: "POST",
      body: JSON.stringify(payload),
    });
    showToast(`Коннектор "${payload.name}" успешно создан`, "success");
    document.getElementById("connection-form").reset();
    if (state.dbTypes.length) {
      document.getElementById("conn-port").value = state.dbTypes[0].default_port || 5432;
    }
    await loadConnections();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function deleteConnection(id) {
  if (!confirm(`Удалить коннектор #${id} и связанные с ним пайплайны?`)) return;
  try {
    await apiRequest(`/api/connections/${id}`, { method: "DELETE" });
    showToast("Коннектор удалён", "success");
    await loadConnections();
  } catch (err) {
    showToast(err.message, "error");
  }
}

// ---------- 3. ПАЙПЛАЙНЫ ----------
async function loadMethods() {
  const methods = await apiRequest("/api/pipelines/methods");
  state.methods = methods;
  const select = document.getElementById("pipe-method");
  select.innerHTML = methods
    .map((m) => `<option value="${m.method_id}">${escapeHtml(m.name)} (${escapeHtml(m.code)})</option>`)
    .join("");
  const upsert = methods.find((m) => m.code === "upsert");
  if (upsert) select.value = String(upsert.method_id);
}

async function onPipelineConnChange() {
  const connId = document.getElementById("pipe-conn").value;
  const tableSelect = document.getElementById("pipe-table");
  const previewBox = document.getElementById("schema-preview-box");
  previewBox.style.display = "none";

  if (!connId) {
    tableSelect.disabled = true;
    tableSelect.innerHTML = `<option value="">Сначала выберите коннектор</option>`;
    return;
  }

  tableSelect.disabled = true;
  tableSelect.innerHTML = `<option value="">Загрузка таблиц...</option>`;

  try {
    const tables = await apiRequest(`/api/connections/${connId}/tables`);
    if (!tables.length) {
      tableSelect.innerHTML = `<option value="">Таблицы не найдены</option>`;
      return;
    }
    tableSelect.disabled = false;
    tableSelect.innerHTML =
      `<option value="">— Выберите таблицу —</option>` +
      tables
        .map(
          (t) =>
            `<option value="${escapeHtml(t.schema_name)}||${escapeHtml(t.table_name)}">${escapeHtml(t.schema_name)}.${escapeHtml(t.table_name)}</option>`
        )
        .join("");
  } catch (err) {
    tableSelect.innerHTML = `<option value="">Ошибка чтения таблиц</option>`;
    showToast(err.message, "error");
  }
}

async function onPipelineTableChange() {
  const connId = document.getElementById("pipe-conn").value;
  const raw = document.getElementById("pipe-table").value;
  const previewBox = document.getElementById("schema-preview-box");
  const wmSelect = document.getElementById("pipe-watermark");

  if (!connId || !raw) {
    previewBox.style.display = "none";
    return;
  }

  const [schemaName, tableName] = raw.split("||");
  const connObj = state.connections.find((c) => String(c.connection_id) === String(connId));
  const prefix = connObj ? connObj.db_type_code : "src";
  document.getElementById("pipe-target").value = `${prefix}_${tableName}`.toLowerCase();

  try {
    const cols = await apiRequest(
      `/api/connections/${connId}/tables/${encodeURIComponent(tableName)}/columns?schema=${encodeURIComponent(schemaName)}`
    );

    document.getElementById("schema-preview-body").innerHTML = cols
      .map(
        (c) => `
      <tr>
        <td><strong>${escapeHtml(c.column_name)}</strong></td>
        <td><span class="code-inline">${escapeHtml(c.source_data_type)}</span></td>
        <td><span class="code-inline">${escapeHtml(c.target_data_type)}</span></td>
        <td>
          ${c.is_primary_key ? '<span class="badge badge-pk">PK</span> ' : ""}
          <span class="muted">${c.is_nullable ? "NULL" : "NOT NULL"}</span>
        </td>
      </tr>`
      )
      .join("");

    wmSelect.innerHTML =
      `<option value="">— Не выбрана —</option>` +
      cols.map((c) => `<option value="${escapeHtml(c.column_name)}">${escapeHtml(c.column_name)} (${escapeHtml(c.target_data_type)})</option>`).join("");

    previewBox.style.display = "block";
  } catch (err) {
    previewBox.style.display = "none";
    showToast(err.message, "error");
  }
}

async function submitPipelineForm(e) {
  e.preventDefault();
  const connId = Number(document.getElementById("pipe-conn").value);
  const rawTable = document.getElementById("pipe-table").value;
  if (!connId || !rawTable) {
    showToast("Выберите коннектор и исходную таблицу", "error");
    return;
  }
  const [sourceSchema, sourceName] = rawTable.split("||");

  const payload = {
    connection_id: connId,
    source_schema: sourceSchema || null,
    source_name: sourceName,
    target_table: document.getElementById("pipe-target").value.trim(),
    method_id: Number(document.getElementById("pipe-method").value),
    schedule_cron: document.getElementById("pipe-cron").value.trim() || null,
    watermark_column: document.getElementById("pipe-watermark").value || null,
    batch_size: Number(document.getElementById("pipe-batch").value) || 10000,
  };

  try {
    const created = await apiRequest("/api/pipelines/", {
      method: "POST",
      body: JSON.stringify(payload),
    });
    showToast(`Пайплайн #${created.pipeline_id} создан и отправлен в Kestra`, "success");
    await loadPipelines();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function loadPipelines() {
  try {
    const items = await apiRequest("/api/pipelines/");
    state.pipelines = items;
    const tbody = document.getElementById("pipelines-body");

    if (!items.length) {
      tbody.innerHTML = `<tr><td colspan="7" class="muted">Пайплайны ещё не созданы</td></tr>`;
      return;
    }

    tbody.innerHTML = items
      .map(
        (p) => `
      <tr>
        <td>#${p.pipeline_id}</td>
        <td>
          <span class="badge badge-db">${escapeHtml(p.db_type_code)}</span>
          <strong>${escapeHtml(p.connection_name)}</strong>
          <div class="muted">${escapeHtml(p.source_schema ? p.source_schema + "." : "")}${escapeHtml(p.source_name)}</div>
        </td>
        <td><span class="code-inline">${escapeHtml(p.target_schema)}.${escapeHtml(p.target_table)}</span></td>
        <td>
          <div>${escapeHtml(p.method_code)}</div>
          <div class="muted">${escapeHtml(p.schedule_cron || "Ручной запуск")}</div>
        </td>
        <td>
          <div>${escapeHtml(p.watermark_column || "—")}</div>
          <div class="muted">${escapeHtml(p.last_watermark_value || "")}</div>
        </td>
        <td>
          ${statusBadge(p.last_status)}
          <div class="muted">${p.is_active ? "Активен" : "Пауза"}</div>
        </td>
        <td>
          <div class="btn-group">
            ${p.db_type_code === "csv"
            ? `<button class="btn btn-secondary btn-sm" onclick="switchTab('csv')">Обновить CSV</button>`
            : `<button class="btn btn-primary btn-sm" onclick="runPipeline(${p.pipeline_id})">▶ Запуск</button>
            <button class="btn btn-secondary btn-sm" onclick="togglePipeline(${p.pipeline_id})">${p.is_active ? "Пауза" : "Вкл"}</button>`}
            <button class="btn btn-secondary btn-sm" onclick="openLogsModal(${p.pipeline_id}, '${escapeHtml(p.target_table)}')">Логи</button>
            <button class="btn btn-danger btn-sm" onclick="deletePipeline(${p.pipeline_id})">Удалить</button>
          </div>
        </td>
      </tr>`
      )
      .join("");
  } catch (err) {
    showToast(`Ошибка загрузки пайплайнов: ${err.message}`, "error");
  }
}

async function runPipeline(id) {
  try {
    const run = await apiRequest(`/api/pipelines/${id}/run`, { method: "POST" });
    showToast(`Пайплайн #${id} запущен (run_id=${run.run_id})`, "success");
    if (state.activeTab === "pipelines") loadPipelines();
    if (state.activeTab === "dashboard") loadDashboard();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function togglePipeline(id) {
  try {
    await apiRequest(`/api/pipelines/${id}/toggle`, { method: "POST" });
    showToast(`Статус активности пайплайна #${id} обновлён`, "success");
    await loadPipelines();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function deletePipeline(id) {
  if (!confirm(`Удалить пайплайн #${id} из платформы и Kestra?`)) return;
  try {
    await apiRequest(`/api/pipelines/${id}`, { method: "DELETE" });
    showToast(`Пайплайн #${id} удалён`, "success");
    await loadPipelines();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function openLogsModal(pipelineId, targetTable) {
  document.getElementById("logs-modal-title").textContent = `Логи запусков — #${pipelineId} (${targetTable})`;
  document.getElementById("logs-modal").style.display = "flex";
  const tbody = document.getElementById("logs-modal-body");
  tbody.innerHTML = `<tr><td colspan="6" class="muted">Загрузка...</td></tr>`;

  try {
    const runs = await apiRequest(`/api/pipelines/${pipelineId}/runs`);
    if (!runs.length) {
      tbody.innerHTML = `<tr><td colspan="6" class="muted">Запусков ещё не было</td></tr>`;
      return;
    }
    tbody.innerHTML = runs
      .map(
        (r) => `
      <tr>
        <td>#${r.run_id}</td>
        <td>${formatDate(r.started_at)}</td>
        <td>${formatDate(r.finished_at)}</td>
        <td>${statusBadge(r.status)}</td>
        <td>${r.rows_loaded ?? 0}</td>
        <td>
          <div class="code-inline">${escapeHtml(r.engine_execution_id || "—")}</div>
          ${r.error_message ? `<div style="color:#991b1b;margin-top:4px;">${escapeHtml(r.error_message)}</div>` : ""}
        </td>
      </tr>`
      )
      .join("");
  } catch (err) {
    tbody.innerHTML = `<tr><td colspan="6" style="color:#991b1b;">${escapeHtml(err.message)}</td></tr>`;
  }
}

function closeLogsModal() {
  document.getElementById("logs-modal").style.display = "none";
}

// ---------- 4. ПРОСМОТР DWH ----------
async function loadDwhTables() {
  try {
    const tables = await apiRequest("/api/data/tables");
    state.dwhTables = tables;
    const select = document.getElementById("viewer-table-select");

    if (!tables.length) {
      select.innerHTML = `<option value="">В DWH пока нет таблиц</option>`;
      document.getElementById("viewer-thead").innerHTML = "";
      document.getElementById("viewer-tbody").innerHTML = "";
      return;
    }

    const currentKey = state.viewer.schema && state.viewer.table ? `${state.viewer.schema}.${state.viewer.table}` : null;
    select.innerHTML = tables
      .map(
        (t) =>
          `<option value="${escapeHtml(t.schema_name)}||${escapeHtml(t.table_name)}">${escapeHtml(t.schema_name)}.${escapeHtml(t.table_name)} (${t.row_count} строк)</option>`
      )
      .join("");

    if (currentKey && tables.some((t) => `${t.schema_name}.${t.table_name}` === currentKey)) {
      select.value = `${state.viewer.schema}||${state.viewer.table}`;
    } else {
      state.viewer.schema = tables[0].schema_name;
      state.viewer.table = tables[0].table_name;
      state.viewer.page = 1;
      state.viewer.sortBy = null;
      state.viewer.filterCol = "";
      state.viewer.filterVal = "";
    }

    await loadTableData();
  } catch (err) {
    showToast(`Ошибка загрузки таблиц DWH: ${err.message}`, "error");
  }
}

async function loadTableData() {
  const v = state.viewer;
  if (!v.schema || !v.table) return;

  const params = new URLSearchParams({
    page: String(v.page),
    page_size: String(v.pageSize),
    sort_order: v.sortOrder,
  });
  if (v.sortBy) params.set("sort_by", v.sortBy);
  if (v.filterCol && v.filterVal !== "") {
    params.set("filter_col", v.filterCol);
    params.set("filter_op", v.filterOp);
    params.set("filter_val", v.filterVal);
  }

  try {
    const res = await apiRequest(
      `/api/data/tables/${encodeURIComponent(v.schema)}/${encodeURIComponent(v.table)}?${params.toString()}`
    );
    v.columns = res.columns;

    // Заполняем селектор колонок фильтрации
    const filterColSelect = document.getElementById("viewer-filter-col");
    filterColSelect.innerHTML =
      `<option value="">— Все —</option>` +
      res.columns.map((c) => `<option value="${escapeHtml(c.name)}">${escapeHtml(c.name)} (${escapeHtml(c.type)})</option>`).join("");
    filterColSelect.value = v.filterCol;

    // Заголовки с кликабельной сортировкой
    const thead = document.getElementById("viewer-thead");
    thead.innerHTML = `<tr>${res.columns
      .map((c) => {
        const arrow = v.sortBy === c.name ? (v.sortOrder === "asc" ? " ▲" : " ▼") : "";
        return `<th class="sortable" onclick="toggleSort('${escapeHtml(c.name)}')">${escapeHtml(c.name)}${arrow}</th>`;
      })
      .join("")}</tr>`;

    // Строки таблицы
    const tbody = document.getElementById("viewer-tbody");
    if (!res.rows.length) {
      tbody.innerHTML = `<tr><td colspan="${res.columns.length}" class="muted">Нет записей по заданным условиям</td></tr>`;
    } else {
      tbody.innerHTML = res.rows
        .map(
          (row) => `<tr>${res.columns
            .map((c) => {
              const val = row[c.name];
              if (val === null || val === undefined) return `<td><span class="null-val">NULL</span></td>`;
              return `<td>${escapeHtml(val)}</td>`;
            })
            .join("")}</tr>`
        )
        .join("");
    }

    document.getElementById("viewer-meta").textContent =
      `Таблица: ${res.schema_name}.${res.table_name} • Найдено строк: ${res.total_rows}`;
    document.getElementById("page-indicator").textContent = `Страница ${res.page} из ${res.total_pages}`;
    document.getElementById("btn-prev-page").disabled = res.page <= 1;
    document.getElementById("btn-next-page").disabled = res.page >= res.total_pages;
  } catch (err) {
    showToast(err.message, "error");
  }
}

function toggleSort(colName) {
  if (state.viewer.sortBy === colName) {
    state.viewer.sortOrder = state.viewer.sortOrder === "asc" ? "desc" : "asc";
  } else {
    state.viewer.sortBy = colName;
    state.viewer.sortOrder = "asc";
  }
  state.viewer.page = 1;
  loadTableData();
}

// ---------- ИНИЦИАЛИЗАЦИЯ ----------
// ---------- 5. ЗАГРУЗКА CSV ----------
async function apiUpload(url, formData) {
  const resp = await fetch(url, { method: "POST", body: formData });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    throw new Error(data.detail || `HTTP ${resp.status}`);
  }
  return data;
}

function suggestTableName(filename) {
  const base = filename.replace(/\.[^.]+$/, "").toLowerCase();
  const clean = base.replace(/[^a-z0-9_]+/g, "_").replace(/^_+|_+$/g, "");
  return `csv_${clean || "import"}`;
}

async function previewCsvFile() {
  const fileInput = document.getElementById("csv-file");
  if (!fileInput.files.length) {
    showToast("Сначала выберите CSV-файл", "error");
    return;
  }

  const fd = new FormData();
  fd.append("file", fileInput.files[0]);
  fd.append("delimiter", document.getElementById("csv-delimiter").value);
  fd.append("encoding", document.getElementById("csv-encoding").value);

  try {
    const res = await apiUpload("/api/csv/preview", fd);
    document.getElementById("csv-meta-info").textContent =
      `Кодировка: ${res.encoding} • Разделитель: "${res.delimiter}" • Строк: ${res.total_rows}`;

    document.getElementById("csv-schema-body").innerHTML = res.columns
      .map(
        (c) => `
      <tr>
        <td>${escapeHtml(c.original_name)}</td>
        <td><strong>${escapeHtml(c.column_name)}</strong></td>
        <td><span class="code-inline">${escapeHtml(c.target_data_type)}</span></td>
        <td class="muted">${c.is_nullable ? "NULL" : "NOT NULL"}</td>
      </tr>`
      )
      .join("");

    document.getElementById("csv-sample-thead").innerHTML = `<tr>${res.columns
      .map((c) => `<th>${escapeHtml(c.column_name)}</th>`)
      .join("")}</tr>`;

    document.getElementById("csv-sample-tbody").innerHTML = res.sample_rows.length
      ? res.sample_rows
          .map(
            (row) => `<tr>${res.columns
              .map((c) => `<td>${escapeHtml(row[c.column_name])}</td>`)
              .join("")}</tr>`
          )
          .join("")
      : `<tr><td colspan="${res.columns.length}" class="muted">Нет строк данных</td></tr>`;

    document.getElementById("csv-preview-card").style.display = "block";
    showToast("Структура CSV успешно определена", "success");
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function submitCsvForm(e) {
  e.preventDefault();
  const fileInput = document.getElementById("csv-file");
  if (!fileInput.files.length) {
    showToast("Выберите CSV-файл", "error");
    return;
  }

  const fd = new FormData();
  fd.append("file", fileInput.files[0]);
  fd.append("target_table", document.getElementById("csv-target").value.trim());
  fd.append("load_mode", document.getElementById("csv-mode").value);
  fd.append("delimiter", document.getElementById("csv-delimiter").value);
  fd.append("encoding", document.getElementById("csv-encoding").value);

  try {
    const res = await apiUpload("/api/csv/upload", fd);
    showToast(
      `Загружено ${res.rows_loaded} строк в ${res.target_schema}.${res.target_table}`,
      "success"
    );
    state.viewer.schema = res.target_schema;
    state.viewer.table = res.target_table;
    state.viewer.page = 1;
    state.viewer.sortBy = null;
    state.viewer.filterCol = "";
    state.viewer.filterVal = "";
    document.getElementById("viewer-filter-val").value = "";
    switchTab("viewer");
  } catch (err) {
    showToast(err.message, "error");
  }
}

// ---------- 6. ВИТРИНЫ (ELT) ----------
async function loadMartPresets() {
  try {
    const presets = await apiRequest("/api/marts/presets");
    state.martPresets = presets;
    const bar = document.getElementById("mart-presets-bar");
    if (!presets.length) {
      bar.innerHTML = `<span class="muted">Загрузите данные в etl_raw, чтобы появились готовые шаблоны витрин</span>`;
      return;
    }
    bar.innerHTML =
      `<span class="muted">Готовые шаблоны:</span>` +
      presets
        .map(
          (p, idx) =>
            `<button type="button" class="btn btn-secondary btn-sm" onclick="applyMartPreset(${idx})">${escapeHtml(p.name)}</button>`
        )
        .join("");
  } catch (err) {
    showToast(`Ошибка загрузки шаблонов: ${err.message}`, "error");
  }
}

function applyMartPreset(index) {
  const p = state.martPresets[index];
  if (!p) return;
  resetMartForm();
  document.getElementById("mart-name").value = p.name;
  document.getElementById("mart-target").value = p.target_table;
  document.getElementById("mart-materialization").value = p.materialization || "table";
  document.getElementById("mart-desc").value = p.description || "";
  document.getElementById("mart-sql").value = p.sql_query;
  showToast(`Подставлен шаблон «${p.name}»`, "info");
}

function resetMartForm() {
  document.getElementById("mart-edit-id").value = "";
  document.getElementById("mart-form").reset();
  document.getElementById("mart-target").disabled = false;
  document.getElementById("mart-form-title").textContent = "Конструктор SQL-витрины";
  document.getElementById("btn-mart-submit").textContent = "Сохранить и собрать в etl_mart";
  document.getElementById("btn-mart-cancel-edit").style.display = "none";
  document.getElementById("mart-preview-box").style.display = "none";
}

function editMart(martId) {
  const m = state.marts.find((item) => item.mart_id === martId);
  if (!m) return;
  document.getElementById("mart-edit-id").value = String(m.mart_id);
  document.getElementById("mart-name").value = m.name;
  document.getElementById("mart-target").value = m.target_table;
  document.getElementById("mart-target").disabled = true;
  document.getElementById("mart-materialization").value = m.materialization;
  document.getElementById("mart-desc").value = m.description || "";
  document.getElementById("mart-sql").value = m.sql_query;
  document.getElementById("mart-form-title").textContent = `Редактирование витрины #${m.mart_id}`;
  document.getElementById("btn-mart-submit").textContent = "Сохранить и пересобрать";
  document.getElementById("btn-mart-cancel-edit").style.display = "inline-block";
  window.scrollTo({ top: 0, behavior: "smooth" });
}

async function previewMartSql() {
  const sql = document.getElementById("mart-sql").value.trim();
  if (!sql) {
    showToast("Введите SQL-запрос для предпросмотра", "error");
    return;
  }
  try {
    const res = await apiRequest("/api/marts/preview", {
      method: "POST",
      body: JSON.stringify({ sql_query: sql }),
    });
    document.getElementById("mart-preview-meta").textContent =
      `Предпросмотр результата • Колонок: ${res.columns.length} • Показано строк: ${res.preview_count}`;
    document.getElementById("mart-preview-thead").innerHTML = `<tr>${res.columns
      .map((c) => `<th>${escapeHtml(c)}</th>`)
      .join("")}</tr>`;
    document.getElementById("mart-preview-tbody").innerHTML = res.rows.length
      ? res.rows
          .map(
            (row) => `<tr>${res.columns
              .map((c) => {
                const val = row[c];
                return val === null || val === undefined
                  ? `<td><span class="null-val">NULL</span></td>`
                  : `<td>${escapeHtml(val)}</td>`;
              })
              .join("")}</tr>`
          )
          .join("")
      : `<tr><td colspan="${res.columns.length}" class="muted">Запрос вернул 0 строк</td></tr>`;
    document.getElementById("mart-preview-box").style.display = "block";
    showToast("SQL валиден, предпросмотр сформирован", "success");
  } catch (err) {
    document.getElementById("mart-preview-box").style.display = "none";
    showToast(err.message, "error");
  }
}

async function submitMartForm(e) {
  e.preventDefault();
  const editId = document.getElementById("mart-edit-id").value;
  const payload = {
    name: document.getElementById("mart-name").value.trim(),
    target_table: document.getElementById("mart-target").value.trim(),
    materialization: document.getElementById("mart-materialization").value,
    description: document.getElementById("mart-desc").value.trim() || null,
    sql_query: document.getElementById("mart-sql").value.trim(),
  };

  try {
    if (editId) {
      await apiRequest(`/api/marts/${editId}`, {
        method: "PUT",
        body: JSON.stringify(payload),
      });
      const rebuilt = await apiRequest(`/api/marts/${editId}/build`, { method: "POST" });
      showToast(
        `Витрина etl_mart.${rebuilt.target_table} обновлена (${rebuilt.rows_affected} строк за ${rebuilt.duration_ms} мс)`,
        "success"
      );
    } else {
      const created = await apiRequest("/api/marts/", {
        method: "POST",
        body: JSON.stringify({ ...payload, build_immediately: true }),
      });
      showToast(
        `Витрина etl_mart.${created.target_table} собрана (${created.rows_affected} строк за ${created.duration_ms} мс)`,
        "success"
      );
    }
    resetMartForm();
    await loadMarts();
  } catch (err) {
    showToast(err.message, "error");
    await loadMarts();
  }
}

async function loadMarts() {
  try {
    const items = await apiRequest("/api/marts/");
    state.marts = items;
    const tbody = document.getElementById("marts-body");
    if (!items.length) {
      tbody.innerHTML = `<tr><td colspan="7" class="muted">Витрины ещё не созданы — выберите готовый шаблон выше или напишите SQL</td></tr>`;
      return;
    }
    tbody.innerHTML = items
      .map(
        (m) => `
      <tr>
        <td>#${m.mart_id}</td>
        <td>
          <strong>${escapeHtml(m.name)}</strong>
          <div><span class="code-inline">etl_mart.${escapeHtml(m.target_table)}</span></div>
          ${m.description ? `<div class="muted">${escapeHtml(m.description)}</div>` : ""}
          ${m.last_error ? `<div style="color:#991b1b;margin-top:4px;">${escapeHtml(m.last_error)}</div>` : ""}
        </td>
        <td><span class="badge badge-db">${escapeHtml(m.materialization.toUpperCase())}</span></td>
        <td>${statusBadge(m.last_status)}</td>
        <td>
          <div><strong>${m.rows_affected ?? 0}</strong> строк</div>
          <div class="muted">${m.duration_ms ?? 0} мс</div>
        </td>
        <td>${formatDate(m.last_run_at)}</td>
        <td>
          <div class="btn-group">
            <button class="btn btn-primary btn-sm" onclick="buildMart(${m.mart_id})">▶ Собрать</button>
            <button class="btn btn-secondary btn-sm" onclick="openMartInViewer('${escapeHtml(m.target_table)}')">В DWH</button>
            <button class="btn btn-secondary btn-sm" onclick="editMart(${m.mart_id})">Изменить</button>
            <button class="btn btn-danger btn-sm" onclick="deleteMart(${m.mart_id})">Удалить</button>
          </div>
        </td>
      </tr>`
      )
      .join("");
  } catch (err) {
    showToast(`Ошибка загрузки витрин: ${err.message}`, "error");
  }
}

async function buildMart(martId) {
  try {
    const res = await apiRequest(`/api/marts/${martId}/build`, { method: "POST" });
    showToast(
      `Витрина etl_mart.${res.target_table} пересобрана (${res.rows_affected} строк за ${res.duration_ms} мс)`,
      "success"
    );
    await loadMarts();
  } catch (err) {
    showToast(err.message, "error");
    await loadMarts();
  }
}

async function buildAllMarts() {
  try {
    const res = await apiRequest("/api/marts/build-all", { method: "POST" });
    showToast(
      `Пересчёт завершён: успешно ${res.completed} из ${res.total}` + (res.failed ? `, ошибок: ${res.failed}` : ""),
      res.failed ? "error" : "success"
    );
    await loadMarts();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function deleteMart(martId) {
  if (!confirm(`Удалить витрину #${martId} и её таблицу из etl_mart?`)) return;
  try {
    await apiRequest(`/api/marts/${martId}`, { method: "DELETE" });
    showToast("Витрина удалена", "success");
    await loadMarts();
  } catch (err) {
    showToast(err.message, "error");
  }
}

function openMartInViewer(targetTable) {
  state.viewer.schema = "etl_mart";
  state.viewer.table = targetTable;
  state.viewer.page = 1;
  state.viewer.sortBy = null;
  state.viewer.filterCol = "";
  state.viewer.filterVal = "";
  document.getElementById("viewer-filter-val").value = "";
  switchTab("viewer");
}

document.addEventListener("DOMContentLoaded", async () => {
  document.querySelectorAll(".nav-btn").forEach((btn) => {
    btn.addEventListener("click", () => switchTab(btn.dataset.tab));
  });

  document.getElementById("csv-file").addEventListener("change", (e) => {
    if (e.target.files.length) {
        document.getElementById("csv-target").value = suggestTableName(e.target.files[0].name);
    }
  });
  document.getElementById("btn-csv-preview").addEventListener("click", previewCsvFile);
  document.getElementById("csv-form").addEventListener("submit", submitCsvForm);
  
  document.getElementById("btn-mart-preview").addEventListener("click", previewMartSql);
  document.getElementById("mart-form").addEventListener("submit", submitMartForm);
  document.getElementById("btn-mart-cancel-edit").addEventListener("click", resetMartForm);
  document.getElementById("btn-build-all-marts").addEventListener("click", buildAllMarts);

  document.getElementById("conn-db-type").addEventListener("change", (e) => {
    const selected = state.dbTypes.find((t) => String(t.db_type_id) === e.target.value);
    if (selected && selected.default_port) {
      document.getElementById("conn-port").value = selected.default_port;
    }
  });
  document.getElementById("btn-test-conn").addEventListener("click", testConnectionForm);
  document.getElementById("connection-form").addEventListener("submit", submitConnectionForm);

  document.getElementById("pipe-conn").addEventListener("change", onPipelineConnChange);
  document.getElementById("pipe-table").addEventListener("change", onPipelineTableChange);
  document.getElementById("pipeline-form").addEventListener("submit", submitPipelineForm);

  document.getElementById("viewer-table-select").addEventListener("change", (e) => {
    if (!e.target.value) return;
    const [schema, table] = e.target.value.split("||");
    state.viewer.schema = schema;
    state.viewer.table = table;
    state.viewer.page = 1;
    state.viewer.sortBy = null;
    state.viewer.filterCol = "";
    state.viewer.filterVal = "";
    document.getElementById("viewer-filter-val").value = "";
    loadTableData();
  });

  document.getElementById("viewer-page-size").addEventListener("change", (e) => {
    state.viewer.pageSize = Number(e.target.value);
    state.viewer.page = 1;
    loadTableData();
  });

  document.getElementById("btn-apply-filter").addEventListener("click", () => {
    state.viewer.filterCol = document.getElementById("viewer-filter-col").value;
    state.viewer.filterOp = document.getElementById("viewer-filter-op").value;
    state.viewer.filterVal = document.getElementById("viewer-filter-val").value.trim();
    state.viewer.page = 1;
    loadTableData();
  });

  document.getElementById("btn-reset-filter").addEventListener("click", () => {
    state.viewer.filterCol = "";
    state.viewer.filterVal = "";
    state.viewer.sortBy = null;
    state.viewer.page = 1;
    document.getElementById("viewer-filter-col").value = "";
    document.getElementById("viewer-filter-val").value = "";
    loadTableData();
  });

  document.getElementById("btn-prev-page").addEventListener("click", () => {
    if (state.viewer.page > 1) {
      state.viewer.page -= 1;
      loadTableData();
    }
  });

  document.getElementById("btn-next-page").addEventListener("click", () => {
    state.viewer.page += 1;
    loadTableData();
  });

  document.getElementById("logs-modal").addEventListener("click", (e) => {
    if (e.target.id === "logs-modal") closeLogsModal();
  });

  // Автообновление вкладки пайплайнов каждые 5 секунд
  state.refreshTimer = setInterval(() => {
    const enabled = document.getElementById("auto-refresh-toggle").checked;
    if (enabled && state.activeTab === "pipelines") {
      loadPipelines();
    }
  }, 5000);

  try {
    await Promise.all([loadDbTypes(), loadMethods()]);
    await loadDashboard();
  } catch (err) {
    showToast(`Ошибка инициализации: ${err.message}`, "error");
  }
});