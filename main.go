package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	pb "lab2/proto"
)

const (
	StudentName  = "Vlasenko Artem"
	StudentGroud = "KP-31"
	ClientID     = "7ec65c4ea96111c9c15c"
	ClientSecret = "3e36dcb301109b32b3deac06c132e4fac314532f"
	CallbackURI  = "https://localhost:8443/callback"
)

var (
	authURL     = getEnv("AUTH_URL", "http://localhost:8000/login/oauth/authorize")
	tokenURL    = getEnv("TOKEN_URL", "http://localhost:8000/api/login/oauth/access_token")
	userInfoURL = getEnv("USERINFO_URL", "http://localhost:8000/api/userinfo")
)

var availableSymbols = []string{"BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT"}

var httpClient = func() *http.Client {
	pem, err := os.ReadFile("cert.pem")
	if err != nil {
		log.Fatalf("read cert.pem: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		log.Fatal("failed to parse cert.pem")
	}
	tlsCfg := &tls.Config{RootCAs: pool}
	if path := os.Getenv("SSLKEYLOGFILE"); path != "" {
		if f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600); err == nil {
			tlsCfg.KeyLogWriter = f
		}
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg}}
}()

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}


type session struct {
	id      string
	conn    *websocket.Conn
	send    chan []byte
	symbols map[string]bool
}

type hub struct {
	mu       sync.RWMutex
	sessions map[string]*session
	subs     map[string]map[string]*session
}

var globalHub = &hub{
	sessions: make(map[string]*session),
	subs:     make(map[string]map[string]*session),
}

func (h *hub) register(s *session) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sessions[s.id] = s
}

func (h *hub) unregister(s *session) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.sessions, s.id)
	for sym := range s.symbols {
		delete(h.subs[sym], s.id)
	}
}

func (h *hub) subscribe(s *session, symbols []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, sym := range symbols {
		sym = strings.ToUpper(sym)
		s.symbols[sym] = true
		if h.subs[sym] == nil {
			h.subs[sym] = make(map[string]*session)
		}
		h.subs[sym][s.id] = s
	}
	log.Printf("ws: session %s subscribed to %v", s.id, symbols)
}

func (h *hub) broadcast(symbol string, msg []byte) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, s := range h.subs[symbol] {
		select {
		case s.send <- msg:
		default:
		}
	}
}


var errServerShutdown = errors.New("server shutdown")

type rawTicker struct {
	EventType string `json:"e"`
	Symbol    string `json:"s"`
	Close     string `json:"c"`
	Open      string `json:"o"`
	EventT    int64  `json:"E"`
}

func startBinance() {
	streams := make([]string, len(availableSymbols))
	for i, s := range availableSymbols {
		streams[i] = strings.ToLower(s) + "@miniTicker"
	}
	wsURL := "wss://stream.binance.com:443/ws/" + strings.Join(streams, "/")

	for {
		err := connectBinance(wsURL)
		if errors.Is(err, errServerShutdown) {
			log.Println("binance: server shutdown — reconnecting immediately")
			continue
		}
		if err != nil {
			log.Printf("binance: %v — reconnecting in 5s", err)
			time.Sleep(5 * time.Second)
		}
	}
}

func connectBinance(wsURL string) error {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	log.Printf("binance: connected to %s", wsURL)

	conn.SetPingHandler(func(payload string) error {
		return conn.WriteControl(websocket.PongMessage, []byte(payload), time.Now().Add(5*time.Second))
	})

	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}

		// Binance sends this event 10 minutes before the 24-hour forced disconnect.
		if bytes.Contains(msg, []byte(`"serverShutdown"`)) {
			return errServerShutdown
		}

		var tick rawTicker
		if err := json.Unmarshal(msg, &tick); err != nil || tick.Symbol == "" {
			continue
		}

		changePct := ""
		var open, close_ float64
		if _, err := fmt.Sscanf(tick.Open+","+tick.Close, "%f,%f", &open, &close_); err == nil && open != 0 {
			changePct = fmt.Sprintf("%.2f%%", (close_-open)/open*100)
		}

		update := &pb.PriceUpdate{
			Symbol:        tick.Symbol,
			Price:         tick.Close,
			ChangePercent: changePct,
			Timestamp:     tick.EventT,
		}
		encoded, err := proto.Marshal(update)
		if err != nil {
			continue
		}
		globalHub.broadcast(tick.Symbol, encoded)
	}
}


var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func wsHandler(c *gin.Context) {
	tokenStr, err := c.Cookie("token")
	if err != nil || tokenStr == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "missing auth token"})
		return
	}

	req, _ := http.NewRequest("GET", userInfoURL, nil)
	req.Header.Set("Authorization", "Bearer "+tokenStr)
	resp, err := httpClient.Do(req)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "token validation failed"})
		return
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid token"})
		return
	}

	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Printf("ws upgrade: %v", err)
		return
	}

	s := &session{
		id:      fmt.Sprintf("%p", conn),
		conn:    conn,
		send:    make(chan []byte, 64),
		symbols: make(map[string]bool),
	}
	globalHub.register(s)
	globalHub.subscribe(s, availableSymbols)
	log.Printf("ws: session %s opened", s.id)

	defer func() {
		globalHub.unregister(s)
		close(s.send)
		log.Printf("ws: session %s closed", s.id)
	}()

	go func() {
		for msg := range s.send {
			if err := conn.WriteMessage(websocket.BinaryMessage, msg); err != nil {
				conn.Close()
				return
			}
		}
		conn.Close()
	}()

	type clientMsg struct {
		Action  string   `json:"action"`
		Symbols []string `json:"symbols"`
	}
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			break
		}
		var cm clientMsg
		if err := json.Unmarshal(raw, &cm); err != nil {
			continue
		}
		if cm.Action == "subscribe" {
			globalHub.unregister(s)
			s.symbols = make(map[string]bool)
			globalHub.register(s)
			globalHub.subscribe(s, cm.Symbols)
		}
	}
}

func main() {
	go startBinance()

	r := gin.Default()

	r.GET("/", func(c *gin.Context) {
		c.Header("Content-Type", "text/html; charset=utf-8")
		c.String(200, frontendHTML)
	})

	r.GET("/hello", func(c *gin.Context) {
		c.String(200, fmt.Sprintf("Hello from %s %s", StudentName, StudentGroud))
	})

	r.GET("/login", func(c *gin.Context) {
		target := authURL +
			"?client_id=" + ClientID +
			"&redirect_uri=" + url.QueryEscape(CallbackURI) +
			"&response_type=code"
		c.Redirect(302, target)
	})

	r.GET("/callback", func(c *gin.Context) {
		code := c.Query("code")
		if code == "" {
			c.Status(400)
			return
		}

		form := url.Values{}
		form.Set("grant_type", "authorization_code")
		form.Set("code", code)
		form.Set("redirect_uri", CallbackURI)
		form.Set("client_id", ClientID)
		form.Set("client_secret", ClientSecret)

		resp, err := httpClient.Post(tokenURL, "application/x-www-form-urlencoded", strings.NewReader(form.Encode()))
		if err != nil {
			c.String(500, "token request failed: %v", err)
			return
		}
		defer resp.Body.Close()

		body, err := io.ReadAll(resp.Body)
		if err != nil {
			c.String(500, "failed to read token response: %v", err)
			return
		}

		var tokenResp struct {
			AccessToken string `json:"access_token"`
		}
		if err := json.Unmarshal(body, &tokenResp); err != nil || tokenResp.AccessToken == "" {
			c.Data(resp.StatusCode, resp.Header.Get("Content-Type"), body)
			return
		}

		c.SetCookie("token", tokenResp.AccessToken, 3600, "/", "", true, true)
		c.Redirect(302, "/")
	})

	r.GET("/logout", func(c *gin.Context) {
		c.SetCookie("token", "", -1, "/", "", true, true)
		c.Redirect(302, "/")
	})

	r.GET("/user-info", func(c *gin.Context) {
		tokenStr, err := c.Cookie("token")
		if err != nil || tokenStr == "" {
			c.JSON(401, gin.H{"error": "missing token cookie"})
			return
		}

		req, _ := http.NewRequest("GET", userInfoURL, nil)
		req.Header.Set("Authorization", "Bearer "+tokenStr)
		resp, err := httpClient.Do(req)
		if err != nil {
			c.JSON(502, gin.H{"error": "userinfo request failed"})
			return
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			c.JSON(401, gin.H{"error": "invalid or expired token"})
			return
		}

		body, _ := io.ReadAll(resp.Body)
		c.Data(resp.StatusCode, resp.Header.Get("Content-Type"), body)
	})

	r.GET("/ws", wsHandler)

	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if path := os.Getenv("SSLKEYLOGFILE"); path != "" {
		if f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600); err == nil {
			tlsCfg.KeyLogWriter = f
		}
	}

	srv := &http.Server{Addr: ":8443", Handler: r, TLSConfig: tlsCfg}
	log.Fatal(srv.ListenAndServeTLS("cert.pem", "key.pem"))
}

// Frontend 

const frontendHTML = `<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<title>Lab 4</title>
<style>
  body { font-family: monospace; max-width: 700px; margin: 40px auto; padding: 0 16px; }
  h2   { margin-bottom: 4px; }
  .controls { margin: 12px 0; }
  label { margin-right: 12px; cursor: pointer; }
  button { margin-right: 8px; padding: 4px 12px; cursor: pointer; }
  #prices { border-collapse: collapse; width: 100%; margin-top: 12px; }
  #prices th, #prices td { border: 1px solid #ccc; padding: 6px 12px; text-align: left; }
  #prices th { background: #f0f0f0; }
  .up   { color: green; }
  .down { color: red; }
  #status { margin-top: 8px; font-size: 0.85em; color: #666; }
  #result { white-space: pre; margin-top: 8px; font-size: 0.85em; }
</style>
</head>
<body>
<h2>Lab 4 — Binance Live Prices</h2>
<p>Vlasenko Artem, KP-31</p>
<p>
  <a href="/login">Login</a> |
  <button onclick="getUserInfo()">User Info</button> |
  <a href="/logout">Logout</a>
</p>
<pre id="result"></pre>

<hr>
<h3>Real-time prices</h3>
<div class="controls">
  <strong>Subscribe:</strong><br><br>
  <label><input type="checkbox" value="BTCUSDT" checked> BTC/USDT</label>
  <label><input type="checkbox" value="ETHUSDT" checked> ETH/USDT</label>
  <label><input type="checkbox" value="BNBUSDT"> BNB/USDT</label>
  <label><input type="checkbox" value="SOLUSDT"> SOL/USDT</label>
  <label><input type="checkbox" value="XRPUSDT"> XRP/USDT</label>
  <br><br>
  <button onclick="connect()">Connect</button>
  <button onclick="disconnect()">Disconnect</button>
</div>
<div id="status">Not connected.</div>
<table id="prices">
  <thead><tr><th>Symbol</th><th>Price (USDT)</th><th>24h Change</th><th>Updated</th></tr></thead>
  <tbody id="priceBody"></tbody>
</table>

<script>
function decodeVarint(buf, pos) {
  let result = 0, shift = 0;
  while (pos < buf.length) {
    const b = buf[pos++];
    result |= (b & 0x7f) << shift;
    shift += 7;
    if (!(b & 0x80)) break;
  }
  return [result >>> 0, pos];
}

function decodeString(buf, pos) {
  let [len, p] = decodeVarint(buf, pos);
  return [new TextDecoder().decode(buf.slice(p, p + len)), p + len];
}

function decodePriceUpdate(buf) {
  const out = { symbol: '', price: '', changePercent: '', timestamp: 0 };
  let pos = 0;
  while (pos < buf.length) {
    let [tag, p] = decodeVarint(buf, pos);
    pos = p;
    const fieldNum = tag >> 3;
    const wireType = tag & 0x7;
    if (wireType === 2) {
      let [s, np] = decodeString(buf, pos);
      pos = np;
      if (fieldNum === 1) out.symbol = s;
      else if (fieldNum === 2) out.price = s;
      else if (fieldNum === 3) out.changePercent = s;
    } else if (wireType === 0) {
      let [v, np] = decodeVarint(buf, pos);
      pos = np;
      if (fieldNum === 4) out.timestamp = v;
    } else { break; }
  }
  return out;
}

let ws = null;
const rows = {};

function selectedSymbols() {
  return [...document.querySelectorAll('.controls input[type=checkbox]:checked')]
    .map(el => el.value);
}

function setStatus(msg) {
  document.getElementById('status').textContent = msg;
}

async function connect() {
  if (ws) ws.close();

  setStatus('Checking authentication...');
  const check = await fetch('/user-info', { credentials: 'include' });
  if (!check.ok) {
    setStatus('Not authenticated — please log in first.');
    return;
  }

  ws = new WebSocket('wss://' + location.host + '/ws');
  ws.binaryType = 'arraybuffer';

  ws.onopen = () => {
    const syms = selectedSymbols();
    ws.send(JSON.stringify({ action: 'subscribe', symbols: syms }));
    setStatus('Connected — subscribed to: ' + syms.join(', '));
  };

  ws.onmessage = (evt) => {
    const upd = decodePriceUpdate(new Uint8Array(evt.data));
    if (upd.symbol) updateRow(upd);
  };

  ws.onclose = (e) => setStatus('Disconnected' + (e.reason ? ': ' + e.reason : '.'));
  ws.onerror = ()  => setStatus('WebSocket error.');
}

function disconnect() {
  if (ws) { ws.close(); ws = null; }
}

function updateRow(upd) {
  const body  = document.getElementById('priceBody');
  const price = parseFloat(upd.price).toFixed(2);
  const pct   = upd.changePercent || '';
  const cls   = pct.startsWith('-') ? 'down' : 'up';
  const time  = new Date().toLocaleTimeString();

  if (rows[upd.symbol]) {
    rows[upd.symbol].cells[1].textContent = price;
    rows[upd.symbol].cells[2].className   = cls;
    rows[upd.symbol].cells[2].textContent = pct;
    rows[upd.symbol].cells[3].textContent = time;
  } else {
    const tr = body.insertRow();
    tr.insertCell().textContent = upd.symbol;
    const priceCell = tr.insertCell(); priceCell.textContent = price;
    const pctCell   = tr.insertCell(); pctCell.textContent = pct; pctCell.className = cls;
    const timeCell  = tr.insertCell(); timeCell.textContent = time;
    rows[upd.symbol] = tr;
  }
}

async function getUserInfo() {
  const resp = await fetch('/user-info', { credentials: 'include' });
  const text = await resp.text();
  try { document.getElementById('result').textContent = JSON.stringify(JSON.parse(text), null, 2); }
  catch { document.getElementById('result').textContent = text; }
}
</script>
</body>
</html>`
