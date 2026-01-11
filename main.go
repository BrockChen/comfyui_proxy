package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
)

type Backend struct {
	URL          *url.URL
	ReverseProxy *httputil.ReverseProxy
}

type Proxy struct {
	backends []*Backend
	counter  uint64
	// stickySessions maps client_id to a backend index
	stickySessions sync.Map
}

func NewProxy(backendURLs []string) *Proxy {
	p := &Proxy{}
	for _, b := range backendURLs {
		u, err := url.Parse(b)
		if err != nil {
			log.Fatalf("Invalid backend URL %s: %v", b, err)
		}
		p.backends = append(p.backends, &Backend{
			URL:          u,
			ReverseProxy: httputil.NewSingleHostReverseProxy(u),
		})
	}
	return p
}

func (p *Proxy) getBackend(clientID string) *Backend {
	if clientID != "" {
		if val, ok := p.stickySessions.Load(clientID); ok {
			return p.backends[val.(int)]
		}
		// Assignment happens below if not found
	}

	// Logic for assigning and storing
	idx := int(atomic.AddUint64(&p.counter, 1) % uint64(len(p.backends)))
	if clientID != "" {
		p.stickySessions.Store(clientID, idx)
	}
	return p.backends[idx]
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	clientID := r.URL.Query().Get("clientId")
	if clientID == "" {
		clientID = r.URL.Query().Get("client_id")
	}

	// ComfyUI /prompt endpoint often sends client_id in JSON body
	if clientID == "" && (r.Method == "POST" || r.Method == "PUT") && r.URL.Path == "/prompt" {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewBuffer(body)) // Restore for proxy
		var data struct {
			ClientID string `json:"client_id"`
		}
		if err := json.Unmarshal(body, &data); err == nil && data.ClientID != "" {
			clientID = data.ClientID
		}
	}

	// Some upload endpoints might also include clientId in form data
	if clientID == "" && r.Method == "POST" && strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
		// We read the form to get clientId but need to be careful with large files.
		// For simplicity/optimization, ComfyUI usually puts clientId in the query or JSON,
		// but let's handle the form case just in case.
		if err := r.ParseMultipartForm(32 << 20); err == nil {
			clientID = r.FormValue("clientId")
			if clientID == "" {
				clientID = r.FormValue("client_id")
			}
		}
	}

	backend := p.getBackend(clientID)

	// Intercept /history/{id}
	if r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/history/") && len(r.URL.Path) > len("/history/") {
		p.handleHistoryBroadcast(w, r, clientID)
		return
	}

	// Handle WebSocket
	if strings.ToLower(r.Header.Get("Upgrade")) == "websocket" {
		p.proxyWebSocket(w, r, backend)
		return
	}

	// Handle standard HTTP
	log.Printf("Proxying %s %s to %s (client: %s)", r.Method, r.URL.Path, backend.URL.String(), clientID)
	backend.ReverseProxy.ServeHTTP(w, r)
}

func (p *Proxy) handleHistoryBroadcast(w http.ResponseWriter, r *http.Request, clientID string) {
	// If clientID has a sticky mapping, only check that instance
	if clientID != "" {
		if val, ok := p.stickySessions.Load(clientID); ok {
			backend := p.backends[val.(int)]
			log.Printf("Proxying history request for client %s to sticky backend %s", clientID, backend.URL.String())
			backend.ReverseProxy.ServeHTTP(w, r)
			return
		}
	}

	log.Printf("Broadcasting history request (no sticky client): %s", r.URL.Path)

	for _, backend := range p.backends {
		targetURL := *backend.URL
		targetURL.Path = r.URL.Path
		targetURL.RawQuery = r.URL.RawQuery

		req, _ := http.NewRequest("GET", targetURL.String(), nil)
		// Copy headers if needed, though for history simple GET usually suffices
		for k, v := range r.Header {
			req.Header[k] = v
		}

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			continue
		}

		if resp.StatusCode == http.StatusOK {
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil {
				continue
			}

			// ComfyUI returns {} if history not found even with 200 sometimes,
			// or returns a map where the key is the ID.
			// Let's check if it's an empty object.
			if string(body) != "{}" && len(body) > 2 {
				log.Printf("Found history for %s on backend %s", r.URL.Path, backend.URL.String())
				for k, v := range resp.Header {
					w.Header()[k] = v
				}
				w.WriteHeader(resp.StatusCode)
				w.Write(body)
				return
			}
		} else {
			resp.Body.Close()
		}
	}

	log.Printf("History not found for %s in any backend", r.URL.Path)
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("{}"))
}

func (p *Proxy) proxyWebSocket(w http.ResponseWriter, r *http.Request, backend *Backend) {
	log.Printf("Proxying WebSocket %s to %s", r.URL.Path, backend.URL.String())

	backendURL := *backend.URL
	backendURL.Scheme = "ws"
	if backend.URL.Scheme == "https" {
		backendURL.Scheme = "wss"
	}
	backendURL.Path = r.URL.Path
	backendURL.RawQuery = r.URL.RawQuery

	backConn, resp, err := websocket.DefaultDialer.Dial(backendURL.String(), r.Header)
	if err != nil {
		log.Printf("WebSocket dial error: %v (resp: %+v)", err, resp)
		http.Error(w, "Could not connect to backend", http.StatusBadGateway)
		return
	}
	defer backConn.Close()

	clientConn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade error: %v", err)
		return
	}
	defer clientConn.Close()

	errChan := make(chan error, 2)
	cp := func(dest, src *websocket.Conn) {
		for {
			messageType, payload, err := src.ReadMessage()
			if err != nil {
				errChan <- err
				return
			}
			err = dest.WriteMessage(messageType, payload)
			if err != nil {
				errChan <- err
				return
			}
		}
	}

	go cp(clientConn, backConn)
	go cp(backConn, clientConn)

	<-errChan
}

type Config struct {
	ListenAddr string   `json:"listen_addr"`
	Backends   []string `json:"backends"`
}

func main() {
	configPath := "config.json"
	data, err := os.ReadFile(configPath)
	if err != nil {
		log.Printf("Warning: Could not read %s, using defaults: %v", configPath, err)
		data = []byte(`{"listen_addr": ":8080", "backends": ["http://127.0.0.1:8188"]}`)
	}

	var config Config
	if err := json.Unmarshal(data, &config); err != nil {
		log.Fatalf("Error parsing config: %v", err)
	}

	if len(config.Backends) == 0 {
		log.Fatal("No backends configured")
	}

	proxy := NewProxy(config.Backends)

	log.Printf("ComfyUI Proxy starting on %s...", config.ListenAddr)
	if err := http.ListenAndServe(config.ListenAddr, proxy); err != nil {
		log.Fatal(err)
	}
}
