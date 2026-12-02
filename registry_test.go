// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: MPL-2.0

package cleanhttp

import (
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"
)

func proxyFunc(rawURL string) func(*http.Request) (*url.URL, error) {
	return func(*http.Request) (*url.URL, error) {
		return url.Parse(rawURL)
	}
}

func TestTransportRegistryReusesAndSeparatesKeys(t *testing.T) {
	reg := NewTransportRegistry()
	proxyA := proxyFunc("http://proxy-a.example")
	proxyB := proxyFunc("http://proxy-b.example")
	tlsA := &tls.Config{ServerName: "a.example"}
	tlsB := &tls.Config{ServerName: "b.example"}

	a1 := reg.Transport("a.example", proxyA, tlsA)
	a2 := reg.Transport("a.example", proxyA, tlsA)
	if a1 != a2 {
		t.Fatalf("same key returned different transports")
	}

	if other := reg.Transport("b.example", proxyA, tlsA); other == a1 {
		t.Fatalf("different hosts shared a transport")
	}
	if other := reg.Transport("a.example", proxyB, tlsA); other == a1 {
		t.Fatalf("different proxies shared a transport")
	}
	if other := reg.Transport("a.example", proxyA, tlsB); other == a1 {
		t.Fatalf("different TLS configs shared a transport")
	}
	if a1.TLSClientConfig != tlsA {
		t.Fatalf("transport did not retain its TLS config")
	}
}

func TestTransportRegistryConsumesIdleBudget(t *testing.T) {
	reg := NewTransportRegistry(DefaultMaxIdleConns)
	requested := 30
	allocs := make([]int, 0, 5)
	for i := 0; i < 5; i++ {
		transport := reg.Transport(
			"host-"+string(rune('a'+i)),
			PoolConfig{MaxIdleConnsPerHost: requested},
		)
		allocs = append(allocs, transport.MaxIdleConnsPerHost)
	}

	sum := 0
	for _, n := range allocs {
		sum += n
	}
	if sum != DefaultMaxIdleConns {
		t.Fatalf("allocated %d idle connections, want %d (%v)", sum, DefaultMaxIdleConns, allocs)
	}
	if reg.Allocated() != DefaultMaxIdleConns || reg.Remaining() != 0 {
		t.Fatalf("registry accounting = allocated %d remaining %d", reg.Allocated(), reg.Remaining())
	}
}

func TestTransportRegistryRejectsNonPooledTransport(t *testing.T) {
	reg := NewTransportRegistry()
	template := DefaultTransport()

	a := reg.Transport(template)
	b := reg.Transport(template)
	if a == b {
		t.Fatalf("non-pooled transports must not be registered or shared")
	}
	if reg.Len() != 0 {
		t.Fatalf("registry has %d entries after non-pooled lookup", reg.Len())
	}
	if reg.Has(template) {
		t.Fatalf("registry reported a non-pooled template as present")
	}
	if !a.DisableKeepAlives || a.MaxIdleConnsPerHost != -1 {
		t.Fatalf("non-pooled transport settings were lost")
	}
}

func TestDefaultPooledTransportIsShared(t *testing.T) {
	previous := DefaultTransportRegistry
	DefaultTransportRegistry = NewTransportRegistry()
	defer func() { DefaultTransportRegistry = previous }()

	a := DefaultPooledTransport()
	b := DefaultPooledTransport()
	if a != b {
		t.Fatalf("argument-less pooled transport was not shared")
	}
	if client := DefaultPooledClient(); client.Transport != a {
		t.Fatalf("pooled client did not use the shared transport")
	}

	nonPooled := DefaultTransport()
	if nonPooled == a {
		t.Fatalf("DefaultTransport reused the pooled transport")
	}
	if !nonPooled.DisableKeepAlives || nonPooled.MaxIdleConnsPerHost != -1 {
		t.Fatalf("DefaultTransport is not non-pooled")
	}
	if DefaultPooledTransport() != a {
		t.Fatalf("DefaultTransport mutated the shared pooled transport")
	}
}

func TestTransportRegistryEvictionWaitsForInFlight(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		_, _ = io.WriteString(w, "ok")
	}))
	defer server.Close()

	reg := NewTransportRegistry()
	transport := reg.Transport("in-flight.example")
	client := &http.Client{Transport: transport}

	type result struct {
		resp *http.Response
		err  error
	}
	done := make(chan result, 1)
	go func() {
		resp, err := client.Get(server.URL)
		done <- result{resp: resp, err: err}
	}()

	<-started
	reg.Evict("in-flight.example")
	if _, ok := reg.Lookup("in-flight.example"); !ok {
		t.Fatalf("entry was removed while a request was in flight")
	}
	if reg.Len() != 1 {
		t.Fatalf("registry length = %d, want 1 while in flight", reg.Len())
	}

	close(release)
	res := <-done
	if res.err != nil {
		t.Fatal(res.err)
	}
	_, _ = io.Copy(io.Discard, res.resp.Body)
	_ = res.resp.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for reg.Len() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if reg.Len() != 0 {
		t.Fatalf("entry was not removed after its in-flight request finished")
	}
}

func TestTransportRegistryCloseIdleKeepsEntry(t *testing.T) {
	reg := NewTransportRegistry()
	transport := reg.Transport("idle.example")
	reg.CloseIdleConnections("idle.example")

	got, ok := reg.Lookup("idle.example")
	if !ok || got != transport {
		t.Fatalf("CloseIdleConnections removed or replaced the registry entry")
	}
}

func TestPrintablePathCheckHandlerDoesNotMutateInput(t *testing.T) {
	input := &HandlerInput{}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	handler := PrintablePathCheckHandler(next, input)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/bad%0A", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if input.ErrStatus != 0 {
		t.Fatalf("shared HandlerInput was mutated to %d", input.ErrStatus)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/good", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("valid request status = %d, want %d", rec.Code, http.StatusNoContent)
	}
}

func TestPrintablePathCheckHandlerSingleWriteForSharedInput(t *testing.T) {
	input := &HandlerInput{ErrStatus: http.StatusServiceUnavailable}
	handler := PrintablePathCheckHandler(nil, input)

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := newCountingResponseWriter()
			handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/bad%0A", nil))
			if w.calls != 1 {
				t.Errorf("WriteHeader called %d times, want 1", w.calls)
			}
			if w.code != http.StatusServiceUnavailable {
				t.Errorf("status = %d, want %d", w.code, http.StatusServiceUnavailable)
			}
		}()
	}
	wg.Wait()
	if input.ErrStatus != http.StatusServiceUnavailable {
		t.Fatalf("shared HandlerInput was mutated to %d", input.ErrStatus)
	}
}

type countingResponseWriter struct {
	header http.Header
	code   int
	calls  int
}

func newCountingResponseWriter() *countingResponseWriter {
	return &countingResponseWriter{header: make(http.Header)}
}

func (w *countingResponseWriter) Header() http.Header { return w.header }

func (w *countingResponseWriter) WriteHeader(code int) {
	w.calls++
	w.code = code
}

func (w *countingResponseWriter) Write(p []byte) (int, error) {
	if w.calls == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return len(p), nil
}

func TestTransportRegistryEvictAll(t *testing.T) {
	reg := NewTransportRegistry()
	reg.Transport("a.example")
	reg.Transport("b.example")
	reg.Purge()
	if reg.Len() != 0 {
		t.Fatalf("Purge left %d entries", reg.Len())
	}
	if reg.Remaining() != DefaultMaxIdleConns {
		t.Fatalf("budget was not returned: %d", reg.Remaining())
	}
}

func TestTransportRegistryHostCanonicalization(t *testing.T) {
	reg := NewTransportRegistry()
	a := reg.Transport("Example.COM")
	b := reg.Transport("example.com")
	if a != b {
		t.Fatalf("host names differing only by case should share a transport")
	}
	c := reg.Transport("https://example.com:8443/path")
	if c == a {
		t.Fatalf("different host:port should not share a transport")
	}
}
