// Command faultproxy is a deterministic HTTP fault-injecting reverse proxy for tests.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Rule matches requests and applies one action. Empty match fields match everything.
type Rule struct {
	Method string `json:"method"`
	Path   string `json:"path"`  // substring of the escaped path
	Query  string `json:"query"` // substring of the raw query
	Nth    int    `json:"nth"`   // 1-based matching request; 0 = every matching request

	Action  string            `json:"action"` // respond, drop, drop-response, delay, truncate, corrupt
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body"`
	DelayMs int               `json:"delayMs"`
	Bytes   int64             `json:"bytes"`  // truncate: response body bytes to let through
	Offset  int64             `json:"offset"` // corrupt: response body byte to flip
}

// Entry is one request seen by a proxy.
type Entry struct {
	Method         string `json:"method"`
	Path           string `json:"path"`
	Query          string `json:"query,omitempty"`
	Status         int    `json:"status"` // sent to the client; 0 = connection dropped
	UpstreamStatus int    `json:"upstreamStatus,omitempty"`
	Bytes          int64  `json:"bytes"` // request body bytes read
	ResponseBytes  int64  `json:"responseBytes"`
	Rule           *int   `json:"rule,omitempty"` // index of the applied rule
}

type proxy struct {
	target    *url.URL
	transport http.RoundTripper
	rules     []Rule
	server    *http.Server

	mu   sync.Mutex // guards seen and every Entry
	seen []int
	log  []*Entry
}

func (p *proxy) set(f func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	f()
}

// record logs the request and returns the rule to apply, if any. Every rule counts
// its own matches, whether or not an earlier rule wins.
func (p *proxy) record(r *http.Request) (*Entry, Rule) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e := &Entry{Method: r.Method, Path: r.URL.EscapedPath(), Query: r.URL.RawQuery}
	p.log = append(p.log, e)
	var applied Rule
	for i, rule := range p.rules {
		if rule.Method != "" && !strings.EqualFold(rule.Method, r.Method) ||
			!strings.Contains(e.Path, rule.Path) || !strings.Contains(e.Query, rule.Query) {
			continue
		}
		p.seen[i]++
		if e.Rule == nil && (rule.Nth == 0 || rule.Nth == p.seen[i]) {
			e.Rule, applied = &i, rule
		}
	}
	return e, applied
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(b []byte) (int, error) { return f(b) }
func (f readFunc) Close() error               { return nil }

type writeFunc func([]byte) (int, error)

func (f writeFunc) Write(b []byte) (int, error) { return f(b) }

var hopHeaders = []string{"Connection", "Keep-Alive", "Proxy-Connection", "Te", "Trailer", "Transfer-Encoding", "Upgrade"}

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	e, rule := p.record(r)
	body := readFunc(func(b []byte) (int, error) {
		n, err := r.Body.Read(b)
		p.set(func() { e.Bytes += int64(n) })
		return n, err
	})
	out := writeFunc(func(b []byte) (int, error) {
		// Count first: the client may query the log as soon as the bytes arrive.
		p.set(func() { e.ResponseBytes += int64(len(b)) })
		return w.Write(b)
	})

	switch rule.Action {
	case "drop":
		io.Copy(io.Discard, body)
		panic(http.ErrAbortHandler)
	case "respond":
		io.Copy(io.Discard, body)
		for k, v := range rule.Headers {
			w.Header().Set(k, v)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(rule.Body)))
		p.set(func() { e.Status = rule.Status })
		w.WriteHeader(rule.Status)
		if r.Method != http.MethodHead {
			io.WriteString(out, rule.Body)
		}
		return
	case "delay":
		select {
		case <-time.After(time.Duration(rule.DelayMs) * time.Millisecond):
		case <-r.Context().Done():
			return
		}
	}

	// The clone keeps r.Host, which the client signed.
	req := r.Clone(r.Context())
	req.RequestURI = ""
	req.URL.Scheme, req.URL.Host = p.target.Scheme, p.target.Host
	req.Body = body
	if r.ContentLength == 0 {
		req.Body = nil // a non-nil body of length 0 would be sent chunked
	}
	for _, h := range hopHeaders {
		req.Header.Del(h)
	}
	if _, ok := req.Header["User-Agent"]; !ok {
		req.Header.Set("User-Agent", "") // stops Go from adding its own
	}
	res, err := p.transport.RoundTrip(req)
	if err != nil {
		log.Printf("%s %s: %v", r.Method, e.Path, err)
		p.set(func() { e.Status = http.StatusBadGateway })
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer res.Body.Close()
	p.set(func() { e.UpstreamStatus = res.StatusCode })

	if rule.Action == "drop-response" {
		io.Copy(io.Discard, res.Body)
		panic(http.ErrAbortHandler)
	}

	for _, h := range hopHeaders {
		res.Header.Del(h)
	}
	for k, v := range res.Header {
		w.Header()[k] = v
	}
	if res.Header.Get("Content-Type") == "" {
		w.Header()["Content-Type"] = nil // no sniffing
	}
	p.set(func() { e.Status = res.StatusCode })
	w.WriteHeader(res.StatusCode)

	var src io.Reader = res.Body
	switch rule.Action {
	case "truncate":
		if _, err := io.CopyN(out, src, rule.Bytes); err != nil {
			if errors.Is(err, io.EOF) {
				return // body was not longer than the limit
			}
			panic(http.ErrAbortHandler)
		}
		if n, _ := io.ReadFull(src, make([]byte, 1)); n == 0 {
			return
		}
		http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler)
	case "corrupt":
		var pos int64
		src = readFunc(func(b []byte) (int, error) {
			n, err := res.Body.Read(b)
			if i := rule.Offset - pos; i >= 0 && i < int64(n) {
				b[i] ^= 0x01
			}
			pos += int64(n)
			return n, err
		})
	}
	if _, err := io.Copy(out, src); err != nil {
		panic(http.ErrAbortHandler) // never present a cut body as complete
	}
}

var actions = []string{"respond", "drop", "drop-response", "delay", "truncate", "corrupt"}

func newProxy(target string, rules []Rule) (*proxy, error) {
	u, err := url.Parse(target)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("target must be an http(s) URL")
	}
	// Loopback only, so that this never becomes an open relay.
	if h := u.Hostname(); h != "localhost" && !net.ParseIP(h).IsLoopback() {
		return nil, errors.New("target must be a loopback address")
	}
	for i, r := range rules {
		if !slices.Contains(actions, r.Action) {
			return nil, errors.New("rule " + strconv.Itoa(i) + ": action must be one of " + strings.Join(actions, ", "))
		}
		if r.Action == "respond" && (r.Status < 200 || r.Status > 599) {
			return nil, errors.New("rule " + strconv.Itoa(i) + ": respond needs a status from 200 to 599")
		}
	}
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DisableCompression = true
	t.MaxIdleConnsPerHost = 32
	return &proxy{target: u, transport: t, rules: rules, seen: make([]int, len(rules)), log: []*Entry{}}, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// control is the handler of the control endpoint.
func control() http.Handler {
	var mu sync.Mutex
	proxies := map[string]*proxy{}
	next := 0
	mux := http.NewServeMux()

	mux.HandleFunc("GET /_ctl/health", func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("POST /_ctl/proxies", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Target string `json:"target"`
			Rules  []Rule `json:"rules"`
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields() // a misspelt rule field would silently match everything
		err := dec.Decode(&in)
		var p *proxy
		if err == nil {
			p, err = newProxy(in.Target, in.Rules)
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		p.server = &http.Server{Handler: p}
		go p.server.Serve(l)
		mu.Lock()
		next++
		id := strconv.Itoa(next)
		proxies[id] = p
		mu.Unlock()
		writeJSON(w, http.StatusCreated, map[string]any{
			"id": id, "url": "http://" + l.Addr().String(), "port": l.Addr().(*net.TCPAddr).Port,
		})
	})
	find := func(w http.ResponseWriter, r *http.Request, remove bool) *proxy {
		mu.Lock()
		defer mu.Unlock()
		id := r.PathValue("id")
		p := proxies[id]
		if p == nil {
			http.NotFound(w, r)
		} else if remove {
			delete(proxies, id)
		}
		return p
	}
	mux.HandleFunc("GET /_ctl/proxies/{id}/log", func(w http.ResponseWriter, r *http.Request) {
		p := find(w, r, false)
		if p == nil {
			return
		}
		var out []Entry
		p.set(func() {
			out = make([]Entry, len(p.log))
			for i, e := range p.log {
				out[i] = *e
			}
		})
		writeJSON(w, http.StatusOK, out)
	})
	mux.HandleFunc("DELETE /_ctl/proxies/{id}", func(w http.ResponseWriter, r *http.Request) {
		if p := find(w, r, true); p != nil {
			p.server.Close()
			w.WriteHeader(http.StatusNoContent)
		}
	})
	return mux
}

func main() {
	listen := flag.String("listen", "127.0.0.1:18900", "control address")
	flag.Parse()
	log.Fatal(http.ListenAndServe(*listen, control()))
}
