package worker

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
)

// Handler returns an http.Handler exposing the receive/progress line for the
// operations admin page:
//
//	GET  /worker/                      dashboard HTML with live remaining count
//	GET  /worker/stats                whole-queue Stats as JSON
//	GET  /worker/batches              all batches with progress as JSON
//	GET  /worker/batches/{id}         one batch progress as JSON
//	POST /worker/batches              submit a batch (JSON body: id, handler, items)
//	POST /worker/batches/{id}/retry   requeue failed/dead jobs of a batch
//	POST /worker/jobs/{id}/retry      requeue one failed/dead job
//
// Mount it from the Buffalo app, for example:
//
//	durable, _ := worker.NewDurable("./data/queue")
//	durable.Register("send-email", sendEmailHandler)
//	app.GET("/admin/worker", durable.Handler())
func (w *Durable) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/worker/stats", w.handleStats)
	mux.HandleFunc("/worker/batches", w.handleBatches)
	mux.HandleFunc("/worker/batches/", w.handleBatchRoute)
	mux.HandleFunc("/worker/jobs/", w.handleJobRoute)
	mux.HandleFunc("/worker/", w.handleDashboard)
	return mux
}

func writeJSON(rw http.ResponseWriter, status int, value any) {
	rw.Header().Set("Content-Type", "application/json; charset=utf-8")
	rw.WriteHeader(status)
	_ = json.NewEncoder(rw).Encode(value)
}

func writeErrorJSON(rw http.ResponseWriter, status int, message string) {
	writeJSON(rw, status, map[string]any{"error": message})
}

func (w *Durable) handleStats(rw http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeErrorJSON(rw, http.StatusMethodNotAllowed, "use GET")
		return
	}
	writeJSON(rw, http.StatusOK, w.Stats())
}

func (w *Durable) handleBatches(rw http.ResponseWriter, req *http.Request) {
	switch req.Method {
	case http.MethodGet:
		writeJSON(rw, http.StatusOK, map[string]any{"batches": w.ListBatches()})
	case http.MethodPost:
		w.handleSubmitBatch(rw, req)
	default:
		writeErrorJSON(rw, http.StatusMethodNotAllowed, "use GET or POST")
	}
}

type submitBatchRequest struct {
	ID      string `json:"id"`
	Handler string `json:"handler"`
	Items   []Args `json:"items"`
}

func (w *Durable) handleSubmitBatch(rw http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		writeErrorJSON(rw, http.StatusMethodNotAllowed, "use POST")
		return
	}
	var body submitBatchRequest
	decoder := json.NewDecoder(http.MaxBytesReader(rw, req.Body, 8<<20))
	if err := decoder.Decode(&body); err != nil {
		writeErrorJSON(rw, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	result, err := w.SubmitBatch(Batch{ID: body.ID, Handler: body.Handler, Items: body.Items})
	if err != nil {
		switch {
		case errors.Is(err, ErrBatchConflict):
			writeErrorJSON(rw, http.StatusConflict, err.Error())
		case errors.Is(err, ErrNotStarted), errors.Is(err, ErrWorkerStopped):
			writeErrorJSON(rw, http.StatusServiceUnavailable, err.Error())
		default:
			writeErrorJSON(rw, http.StatusBadRequest, err.Error())
		}
		return
	}
	status := http.StatusOK
	if result.Created {
		status = http.StatusCreated
	}
	writeJSON(rw, status, result)
}

// handleBatchRoute handles /worker/batches/{id} and
// /worker/batches/{id}/retry.
func (w *Durable) handleBatchRoute(rw http.ResponseWriter, req *http.Request) {
	rest := strings.TrimPrefix(req.URL.Path, "/worker/batches/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeJSON(rw, http.StatusOK, map[string]any{"batches": w.ListBatches()})
		return
	}
	batchID := parts[0]
	if len(parts) == 2 && parts[1] == "retry" {
		if req.Method != http.MethodPost {
			writeErrorJSON(rw, http.StatusMethodNotAllowed, "use POST")
			return
		}
		count, err := w.RetryBatch(batchID)
		if err != nil {
			if errors.Is(err, ErrBatchNotFound) {
				writeErrorJSON(rw, http.StatusNotFound, err.Error())
				return
			}
			writeErrorJSON(rw, http.StatusInternalServerError, err.Error())
			return
		}
		progress, _ := w.BatchProgress(batchID)
		writeJSON(rw, http.StatusOK, map[string]any{"retried": count, "progress": progress})
		return
	}
	if len(parts) != 1 {
		writeErrorJSON(rw, http.StatusNotFound, "unknown batch route")
		return
	}
	if req.Method != http.MethodGet {
		writeErrorJSON(rw, http.StatusMethodNotAllowed, "use GET")
		return
	}
	progress, err := w.BatchProgress(batchID)
	if err != nil {
		if errors.Is(err, ErrBatchNotFound) {
			writeErrorJSON(rw, http.StatusNotFound, err.Error())
			return
		}
		writeErrorJSON(rw, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(rw, http.StatusOK, progress)
}

// handleJobRoute handles /worker/jobs/{id}/retry.
func (w *Durable) handleJobRoute(rw http.ResponseWriter, req *http.Request) {
	rest := strings.TrimPrefix(req.URL.Path, "/worker/jobs/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) != 2 || parts[1] != "retry" || parts[0] == "" {
		writeErrorJSON(rw, http.StatusNotFound, "unknown job route")
		return
	}
	if req.Method != http.MethodPost {
		writeErrorJSON(rw, http.StatusMethodNotAllowed, "use POST")
		return
	}
	if err := w.RetryJob(parts[0]); err != nil {
		if errors.Is(err, ErrJobNotFound) {
			writeErrorJSON(rw, http.StatusNotFound, err.Error())
			return
		}
		writeErrorJSON(rw, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(rw, http.StatusOK, map[string]any{"retried": parts[0]})
}

func (w *Durable) handleDashboard(rw http.ResponseWriter, req *http.Request) {
	if req.URL.Path != "/worker/" && req.URL.Path != "/worker" {
		http.NotFound(rw, req)
		return
	}
	rw.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = rw.Write([]byte(dashboardHTML))
}

const dashboardHTML = `<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>批量发信任务进度</title>
<style>
  :root { color-scheme: light; }
  body { font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif; margin: 0; background: #f5f6f8; color: #1f2329; }
  header { background: #1f4e79; color: #fff; padding: 18px 28px; }
  header h1 { margin: 0; font-size: 20px; }
  header p { margin: 6px 0 0; font-size: 13px; opacity: .85; }
  main { max-width: 1080px; margin: 24px auto; padding: 0 20px; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 14px; margin-bottom: 22px; }
  .card { background: #fff; border-radius: 10px; padding: 16px 18px; box-shadow: 0 1px 3px rgba(0,0,0,.08); }
  .card .label { font-size: 13px; color: #646a73; }
  .card .value { font-size: 30px; font-weight: 700; margin-top: 4px; }
  .card.remaining .value { color: #d83931; }
  .card.done .value { color: #2ea121; }
  .card.failed .value { color: #d83931; }
  section { background: #fff; border-radius: 10px; padding: 18px 20px; box-shadow: 0 1px 3px rgba(0,0,0,.08); margin-bottom: 22px; }
  h2 { font-size: 16px; margin: 0 0 12px; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { text-align: left; padding: 9px 8px; border-bottom: 1px solid #eef0f3; }
  th { color: #646a73; font-weight: 600; }
  .badge { display: inline-block; padding: 2px 9px; border-radius: 999px; font-size: 12px; }
  .badge.succeeded { background: #e8f5e9; color: #2ea121; }
  .badge.running { background: #e8f1fd; color: #1f6feb; }
  .badge.pending { background: #f0f1f3; color: #646a73; }
  .badge.failed, .badge.dead { background: #fde8e7; color: #d83931; }
  button { border: 0; border-radius: 6px; background: #1f4e79; color: #fff; padding: 6px 12px; font-size: 12px; cursor: pointer; }
  button:disabled { background: #b6c2cf; cursor: default; }
  .muted { color: #8f959e; font-size: 12px; }
  #error { color: #d83931; font-size: 13px; min-height: 18px; }
  form { display: grid; grid-template-columns: 1fr 1fr 1fr auto; gap: 10px; align-items: end; }
  label { font-size: 12px; color: #646a73; display: block; }
  input, textarea { width: 100%; box-sizing: border-box; margin-top: 4px; padding: 8px 10px; border: 1px solid #d0d3d6; border-radius: 6px; font-size: 13px; }
  textarea { grid-column: 1 / -1; min-height: 64px; font-family: monospace; }
  .row-actions { white-space: nowrap; }
</style>
</head>
<body>
<header>
  <h1>运营后台 · 批量发信任务</h1>
  <p>持久化队列 · 重启续做 · 跨进程互斥 · 坏行隔离 · 失败可重试 · 每 2 秒自动刷新</p>
</header>
<main>
  <div class="cards">
    <div class="card remaining"><div class="label">还剩多少（未完成）</div><div class="value" id="remaining">-</div></div>
    <div class="card"><div class="label">任务总数</div><div class="value" id="total">-</div></div>
    <div class="card done"><div class="label">已成功</div><div class="value" id="succeeded">-</div></div>
    <div class="card failed"><div class="label">失败/待重试/死信</div><div class="value" id="failed">-</div></div>
    <div class="card"><div class="label">执行中 / 排队中</div><div class="value" id="running-pending">-</div></div>
    <div class="card"><div class="label">隔离坏行</div><div class="value" id="corrupt">-</div></div>
  </div>

  <section>
    <h2>提交一批发信任务</h2>
    <form id="submit-form">
      <div>
        <label>批次 ID（相同 ID 重复提交只做一次）</label>
        <input id="batch-id" placeholder="例如 campaign-20261206-01" required>
      </div>
      <div>
        <label>处理函数名</label>
        <input id="handler" value="send-email" required>
      </div>
      <div>
        <label>收件人（每行一个邮箱，作为 item 参数）</label>
        <textarea id="recipients" placeholder="a@example.com&#10;b@example.com"></textarea>
      </div>
      <div>
        <button type="submit">收下任务</button>
      </div>
    </form>
    <p id="submit-result" class="muted"></p>
  </section>

  <section>
    <h2>批次进度</h2>
    <div id="error"></div>
    <table>
      <thead><tr><th>批次</th><th>处理函数</th><th>进度</th><th>剩余</th><th>状态</th><th>操作</th></tr></thead>
      <tbody id="batches"><tr><td colspan="6" class="muted">加载中…</td></tr></tbody>
    </table>
  </section>
</main>
<script>
const statusText = {pending: "排队中", running: "执行中", succeeded: "全部完成", failed: "等待重试", dead: "失败待人工重试"};
function badge(status) { return '<span class="badge ' + status + '">' + (statusText[status] || status) + '</span>'; }
async function refresh() {
  try {
    const [statsRes, batchesRes] = await Promise.all([
      fetch('/worker/stats').then(r => r.json()),
      fetch('/worker/batches').then(r => r.json())
    ]);
    document.getElementById('remaining').textContent = statsRes.remaining ?? 0;
    document.getElementById('total').textContent = statsRes.total ?? 0;
    document.getElementById('succeeded').textContent = statsRes.succeeded ?? 0;
    document.getElementById('failed').textContent = (statsRes.failed ?? 0) + (statsRes.dead ?? 0);
    document.getElementById('running-pending').textContent = (statsRes.running ?? 0) + ' / ' + (statsRes.pending ?? 0);
    document.getElementById('corrupt').textContent = statsRes.corrupt_lines ?? 0;
    const rows = (batchesRes.batches || []).map(b => {
      const pct = b.job_count ? Math.round(b.succeeded * 100 / b.job_count) : 0;
      const canRetry = (b.failed > 0 || b.dead > 0);
      return '<tr>' +
        '<td>' + escapeHtml(b.id) + '</td>' +
        '<td>' + escapeHtml(b.handler) + '</td>' +
        '<td>' + b.succeeded + '/' + b.job_count + ' (' + pct + '%)</td>' +
        '<td><strong>' + b.remaining + '</strong></td>' +
        '<td>' + badge(b.status) + '</td>' +
        '<td class="row-actions"><button data-retry="' + encodeURIComponent(b.id) + '" ' + (canRetry ? '' : 'disabled') + '>重试失败项</button></td>' +
        '</tr>';
    });
    document.getElementById('batches').innerHTML = rows.length ? rows.join('') : '<tr><td colspan="6" class="muted">还没有批次</td></tr>';
    document.getElementById('error').textContent = '';
  } catch (e) {
    document.getElementById('error').textContent = '进度刷新失败：' + e;
  }
}
function escapeHtml(s) { return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
document.getElementById('batches').addEventListener('click', async (ev) => {
  const btn = ev.target.closest('button[data-retry]');
  if (!btn) return;
  const id = decodeURIComponent(btn.dataset.retry);
  btn.disabled = true;
  try {
    const res = await fetch('/worker/batches/' + encodeURIComponent(id) + '/retry', {method: 'POST'});
    const data = await res.json();
    document.getElementById('submit-result').textContent = '批次 ' + id + ' 已重新入队 ' + (data.retried ?? 0) + ' 个任务';
  } catch (e) {
    document.getElementById('error').textContent = '重试失败：' + e;
  }
  refresh();
});
document.getElementById('submit-form').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const id = document.getElementById('batch-id').value.trim();
  const handler = document.getElementById('handler').value.trim();
  const recipients = document.getElementById('recipients').value.split('\n').map(s => s.trim()).filter(Boolean);
  const items = recipients.map(email => ({to: email}));
  const result = document.getElementById('submit-result');
  try {
    const res = await fetch('/worker/batches', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({id, handler, items})
    });
    const data = await res.json();
    if (!res.ok) { result.textContent = '提交失败：' + (data.error || res.status); return; }
    result.textContent = (data.created ? '已收下新批次 ' : '批次已存在，重复提交已合并 ') + id +
      '；剩余 ' + data.progress.remaining + ' 封待发。';
    document.getElementById('recipients').value = '';
    refresh();
  } catch (e) {
    result.textContent = '提交失败：' + e;
  }
});
refresh();
setInterval(refresh, 2000);
</script>
</body>
</html>
`
