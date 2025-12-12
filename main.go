// main.go
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const pollInterval = 5 * time.Second
const tcpTimeout = 3 * time.Second

type ServerState struct {
	Port     int       `json:"port"`
	Name     string    `json:"name"`
	LastSeen time.Time `json:"lastSeen"`
	Data     string    `json:"data"` // raw response string
	Err      string    `json:"err,omitempty"`
}

type Manager struct {
	mu          sync.RWMutex
	dataServers map[int]*ServerState
	cfgServers  map[int]*ServerState
	clients     map[chan []byte]struct{} // SSE clients for main
	cfgClients  map[chan []byte]struct{} // SSE clients for config
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	broadcastMu sync.Mutex
	cfgBroadMu  sync.Mutex
}

func NewManager() *Manager {
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		dataServers: make(map[int]*ServerState),
		cfgServers:  make(map[int]*ServerState),
		clients:     make(map[chan []byte]struct{}),
		cfgClients:  make(map[chan []byte]struct{}),
		ctx:         ctx,
		cancel:      cancel,
	}
}

func (m *Manager) AddServer(port int) {
	m.mu.Lock()
	if _, ok := m.dataServers[port]; ok {
		m.mu.Unlock()
		return
	}
	ds := &ServerState{Port: port, Name: strconv.Itoa(port)}
	m.dataServers[port] = ds

	// config port mapping: +10000 (8008 -> 18008)
	cfgPort := port + 10000
	if _, ok := m.cfgServers[cfgPort]; !ok {
		m.cfgServers[cfgPort] = &ServerState{Port: cfgPort, Name: strconv.Itoa(cfgPort)}
	}
	m.mu.Unlock()

	// start polling goroutines
	m.wg.Add(2)
	go func() {
		defer m.wg.Done()
		m.pollLoop(m.ctx, ds, "keys")
	}()
	go func() {
		defer m.wg.Done()
		m.pollLoop(m.ctx, m.cfgServers[cfgPort], "SHOW")
	}()
}

func (m *Manager) pollLoop(ctx context.Context, s *ServerState, cmd string) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	// immediate first poll
	m.doPollOnce(s, cmd)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.doPollOnce(s, cmd)
		}
	}
}

func (m *Manager) doPollOnce(s *ServerState, cmd string) {
	addr := fmt.Sprintf("127.0.0.1:%d", s.Port)
	conn, err := net.DialTimeout("tcp", addr, tcpTimeout)
	if err != nil {
		m.updateServerResult(s.Port, "", fmt.Sprintf("dial error: %v", err), cmd)
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(tcpTimeout))

	// send command + newline
	_, err = conn.Write([]byte(cmd + "\n"))
	if err != nil {
		m.updateServerResult(s.Port, "", fmt.Sprintf("write error: %v", err), cmd)
		return
	}

	reader := bufio.NewReader(conn)
	var lines []string
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if len(line) > 0 {
				lines = append(lines, strings.TrimSpace(line))
			}
			break
		}
		lines = append(lines, strings.TrimSpace(line))
		// continue until EOF or timeout
	}

	result := strings.Join(lines, "\n")
	if result == "" {
		// try one-shot read
		buf := make([]byte, 4096)
		n, _ := conn.Read(buf)
		if n > 0 {
			result = strings.TrimSpace(string(buf[:n]))
		}
	}

	m.updateServerResult(s.Port, result, "", cmd)
}

func (m *Manager) updateServerResult(port int, data string, errStr string, cmd string) {
	m.mu.Lock()
	// determine which map to update based on whether it's a cfg port (>=10000) or data port
	if port >= 10000 {
		st, ok := m.cfgServers[port]
		if !ok {
			// created after polling started? ignore
			m.mu.Unlock()
			return
		}
		st.Data = data
		st.Err = errStr
		st.LastSeen = time.Now()
	} else {
		st, ok := m.dataServers[port]
		if !ok {
			m.mu.Unlock()
			return
		}
		st.Data = data
		st.Err = errStr
		st.LastSeen = time.Now()
	}
	m.mu.Unlock()

	// broadcast appropriate snapshot depending on port type
	if port >= 10000 {
		m.broadcastConfigSnapshot()
	} else {
		m.broadcastSnapshot()
	}
}

func (m *Manager) snapshotJSON() []byte {
	m.mu.RLock()
	out := make([]*ServerState, 0, len(m.dataServers))
	for _, s := range m.dataServers {
		copy := *s
		out = append(out, &copy)
	}
	m.mu.RUnlock()

	// sort by port ascending for stable order
	sort.Slice(out, func(i, j int) bool { return out[i].Port < out[j].Port })

	b, _ := json.Marshal(out)
	return b
}

func (m *Manager) configSnapshotJSON() []byte {
	m.mu.RLock()
	out := make([]*ServerState, 0, len(m.cfgServers))
	for _, s := range m.cfgServers {
		copy := *s
		out = append(out, &copy)
	}
	m.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool { return out[i].Port < out[j].Port })

	b, _ := json.Marshal(out)
	return b
}

func (m *Manager) broadcastSnapshot() {
	msg := m.snapshotJSON()
	m.broadcastMu.Lock()
	for ch := range m.clients {
		select {
		case ch <- msg:
		default:
		}
	}
	m.broadcastMu.Unlock()
}

func (m *Manager) broadcastConfigSnapshot() {
	msg := m.configSnapshotJSON()
	m.cfgBroadMu.Lock()
	for ch := range m.cfgClients {
		select {
		case ch <- msg:
		default:
		}
	}
	m.cfgBroadMu.Unlock()
}

// SSE for main dashboard
func (m *Manager) sseHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	ch := make(chan []byte, 4)
	m.cfgBroadMu.Lock()
	m.clients[ch] = struct{}{}
	m.cfgBroadMu.Unlock()

	initial := m.snapshotJSON()
	fmt.Fprintf(w, "data: %s\n\n", initial)
	flusher.Flush()

	notify := r.Context().Done()
	go func() {
		<-notify
		m.cfgBroadMu.Lock()
		delete(m.clients, ch)
		m.cfgBroadMu.Unlock()
		close(ch)
	}()

	for {
		select {
		case <-m.ctx.Done():
			return
		case data, ok := <-ch:
			if !ok {
				return
			}
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

// SSE for config dashboard
func (m *Manager) sseConfigHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	ch := make(chan []byte, 4)
	m.cfgBroadMu.Lock()
	m.cfgClients[ch] = struct{}{}
	m.cfgBroadMu.Unlock()

	initial := m.configSnapshotJSON()
	fmt.Fprintf(w, "data: %s\n\n", initial)
	flusher.Flush()

	notify := r.Context().Done()
	go func() {
		<-notify
		m.cfgBroadMu.Lock()
		delete(m.cfgClients, ch)
		m.cfgBroadMu.Unlock()
		close(ch)
	}()

	for {
		select {
		case <-m.ctx.Done():
			return
		case data, ok := <-ch:
			if !ok {
				return
			}
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func (m *Manager) addServerHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	type req struct {
		Port int `json:"port"`
	}
	var rr req
	if err := json.NewDecoder(r.Body).Decode(&rr); err != nil || rr.Port == 0 {
		if err := r.ParseForm(); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		p := r.FormValue("port")
		if p == "" {
			http.Error(w, "missing port", http.StatusBadRequest)
			return
		}
		port, err := strconv.Atoi(p)
		if err != nil {
			http.Error(w, "invalid port", http.StatusBadRequest)
			return
		}
		rr.Port = port
	}
	if rr.Port <= 0 || rr.Port > 65535 {
		http.Error(w, "invalid port", http.StatusBadRequest)
		return
	}
	m.AddServer(rr.Port)
	w.Header().Set("Content-Type", "application/json")
	w.Write(m.snapshotJSON())
}

func (m *Manager) uiHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, indexHTML)
}

func (m *Manager) configPageHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, configHTML)
}

func main() {
	manager := NewManager()

	// defaults
	for _, p := range []int{8008, 8009, 8010, 8011} {
		manager.AddServer(p)
	}

	http.HandleFunc("/", manager.uiHandler)
	http.HandleFunc("/events", manager.sseHandler)
	http.HandleFunc("/add-server", manager.addServerHandler)
	http.HandleFunc("/config", manager.configPageHandler)
	http.HandleFunc("/events-config", manager.sseConfigHandler)

	addr := ":8080"
	log.Printf("Starting UI server on %s ...", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}

// ---------- UI ----------

const indexHTML = `<!doctype html>
<html><head>
<meta charset="utf-8">
<title>TCP Servers — Columns</title>
<style>
body { font-family: system-ui, -apple-system, "Segoe UI", Roboto, Arial; margin: 12px; }
.header { display:flex; gap:12px; align-items:center; margin-bottom:12px; }
button { padding:6px 10px; border-radius:6px; border:1px solid #ccc; background:#f7f7f7; cursor:pointer; }
.grid { display: grid; grid-auto-flow: column; grid-auto-columns: 320px; gap:12px; align-items:start; overflow-x:auto; padding-bottom:12px; }
.server { border:1px solid #ddd; padding:12px; border-radius:8px; min-height:140px; background:#fff; box-shadow:0 1px 2px rgba(0,0,0,0.03); }
.server .port { font-weight:700; margin-bottom:6px; }
textarea { width:100%; height:140px; font-family:monospace; resize:none; }
.add { margin-left:auto; display:flex; gap:8px; align-items:center; }
.note { font-size:0.9rem; color:#666; margin-left:8px; }
</style>
</head><body>
<div class="header">
  <h2>TCP Servers — Live Keys (columns)</h2>
  <div class="add">
    <input id="port" type="number" min="1" max="65535" value="8020" />
    <button id="addBtn">Add Server</button>
    <button id="goConfig">Config Page</button>
  </div>
</div>

<div id="servers" class="grid"></div>
<div class="note">Servers are shown as columns. Adding a server also starts watching its config port (port+10000).</div>

<script>
const serversDiv = document.getElementById('servers');
const evt = new EventSource('/events');

function render(list){
  serversDiv.innerHTML = '';
  if(!list || list.length===0){
    serversDiv.innerHTML = '<p>No servers configured.</p>';
    return;
  }
  list.forEach(s => {
    const el = document.createElement('div');
    el.className = 'server';
    const lastSeen = s.lastSeen ? new Date(s.lastSeen).toLocaleString() : '-';
    el.innerHTML = '<div class="port">Port: ' + s.port + ' <small>(' + lastSeen + ')</small></div>'
                 + '<div><strong>Keys / Data:</strong></div>'
                 + '<textarea readonly>' + (s.data || (s.err || '')) + '</textarea>'
                 + '<div style="margin-top:8px"><button class="cfgBtn" data-port="' + s.port + '">View Config</button></div>';
    serversDiv.appendChild(el);
  });

  // attach click handlers to config buttons
  document.querySelectorAll('.cfgBtn').forEach(b=>{
    b.onclick = () => {
      const p = b.getAttribute('data-port');
      // open config page and scroll to the server's config port
      window.location = '/config#' + p;
    };
  });
}

evt.onmessage = function(e){
  try{
    const data = JSON.parse(e.data);
    render(data);
  }catch(err){
    console.error('bad json', err, e.data);
  }
};

evt.onerror = function(e){
  console.warn('eventsource error', e);
};

document.getElementById('addBtn').addEventListener('click', async () => {
  const port = parseInt(document.getElementById('port').value, 10);
  if(!port || port < 1 || port > 65535) {
    return alert('invalid port');
  }
  try {
    const res = await fetch('/add-server', {
      method: 'POST',
      headers: {'Content-Type':'application/json'},
      body: JSON.stringify({port})
    });
    if(!res.ok) {
      alert('failed to add server');
      return;
    }
    alert('added ' + port + ' (config: ' + (port+10000) + ')');
  } catch(err) {
    alert('error: ' + err.message);
  }
});

document.getElementById('goConfig').addEventListener('click', ()=> {
  window.location = '/config';
});
</script>
</body></html>`

const configHTML = `<!doctype html>
<html><head>
<meta charset="utf-8">
<title>Config — Rows</title>
<style>
body { font-family: system-ui, -apple-system, "Segoe UI", Roboto, Arial; margin: 12px; }
.header { display:flex; gap:12px; align-items:center; margin-bottom:12px; }
.table { width:100%; border-collapse:collapse; }
.row { border-bottom:1px solid #eee; padding:8px 0; display:flex; gap:12px; align-items:flex-start; }
.col { min-width:160px; font-weight:700; }
.pre { white-space:pre-wrap; font-family:monospace; background:#fafafa; padding:8px; border-radius:6px; border:1px solid #eee; flex:1; }
.back { margin-left:auto; }
</style>
</head><body>
<div class="header">
  <h2>Config Data (SHOW)</h2>
  <button id="back">Back</button>
</div>

<div id="cfglist"></div>

<script>
const cfgDiv = document.getElementById('cfglist');
const evt = new EventSource('/events-config');

function render(list){
  cfgDiv.innerHTML = '';
  if(!list || list.length===0){
    cfgDiv.innerHTML = '<p>No config servers configured.</p>';
    return;
  }
  list.forEach(s => {
    // map config port back to data port anchor if present: e.g. 18008 -> 8008
    const anchorPort = s.port - 10000;
    const el = document.createElement('div');
    el.className = 'row';
    el.innerHTML = '<div class="col">Port: ' + s.port + (anchorPort>0 ? (' <small>(data:' + anchorPort + ')</small>') : '') + '</div>'
                 + '<div class="pre">' + (s.data || (s.err || '')) + '</div>'
                 + '<div><button class="scrollTo" data-anchor="' + anchorPort + '">Go to data</button></div>';
    cfgDiv.appendChild(el);
  });

  document.querySelectorAll('.scrollTo').forEach(b=>{
    b.onclick = () => {
      const a = b.getAttribute('data-anchor');
      if(!a || a==='0') return;
      // open main page and anchor
      window.location = '/#' + a;
    }
  });
}

evt.onmessage = function(e){
  try{
    const data = JSON.parse(e.data);
    render(data);
    // if there is a hash filter (when opened from main), scroll to it
    if(window.location.hash) {
      const hash = window.location.hash.substring(1);
      // attempt to find element or just highlight
      const rows = document.querySelectorAll('.row');
      rows.forEach(r=>{
        if(r.textContent.includes(hash)) {
          r.style.background = '#ffffe6';
          r.scrollIntoView({behavior:'smooth', block:'center'});
        } else {
          r.style.background = '';
        }
      });
    }
  }catch(err){
    console.error('bad json', err, e.data);
  }
};

evt.onerror = function(e){
  console.warn('eventsource error', e);
};

document.getElementById('back').addEventListener('click', ()=> window.location = '/');
</script>
</body></html>`
