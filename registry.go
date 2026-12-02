// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: MPL-2.0

package cleanhttp

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// DefaultMaxIdleConns is the transport-wide idle connection budget shared by
// the entries in a TransportRegistry. It matches the MaxIdleConns value used
// by DefaultPooledTransport and http.DefaultTransport.
const DefaultMaxIdleConns = 100

const (
	defaultMaxIdleConns = DefaultMaxIdleConns
	maxIdleConns        = DefaultMaxIdleConns
	MaxIdleConns        = DefaultMaxIdleConns
)

// TransportKey identifies a pooled transport. Host alone is insufficient:
// two callers talking to the same host through different proxies or with
// different TLS client configurations must never share a handshake or a
// certificate.
//
// The fields are intentionally permissive so callers can pass whichever form
// they already have: a proxy function, proxy URL, *tls.Config, and so on.
type TransportKey struct {
	Host            string
	Proxy           any
	ProxyFunc       any
	ProxyURL        any
	TLSClientConfig any
	TLSConfig       any
	TLS             any
	TLSCert         any
	NoProxy         bool
	NonPooled       bool
}

// PoolConfig describes a pooled transport lookup. It is an optional,
// declarative alternative to passing individual values to Registry.Transport.
type PoolConfig struct {
	Host                string
	Proxy               any
	ProxyFunc           any
	ProxyURL            any
	TLSClientConfig     any
	TLSConfig           any
	TLS                 any
	TLSCert             any
	MaxIdleConns        int
	MaxIdleConnsPerHost int
	DisableKeepAlives   bool
	NoProxy             bool
	NonPooled           bool
}

// TransportOptions and PoolOptions are aliases for PoolConfig.
type TransportOptions = PoolConfig

// PoolOptions is an alias for PoolConfig.
type PoolOptions = PoolConfig

// transportKey is the comparable internal registry key.
type transportKey struct {
	host      string
	proxy     any
	proxyURL  any
	tlsConfig any
	tls       any
}

// defaultTransportKey is used by the argument-less pooled constructors. It
// keeps the historical package-wide default pool separate from a caller that
// explicitly registers the empty host.
type defaultTransportKey struct{}

type transportRequest struct {
	key                 TransportKey
	host                string
	proxy               any
	proxySet            bool
	proxyURL            any
	tlsConfig           any
	tlsSet              bool
	maxIdleConns        int
	maxIdleConnsPerHost int
	template            *http.Transport
	nonPooled           bool
}

type transportEntry struct {
	registry   *TransportRegistry
	key        transportKey
	transport  *http.Transport
	allocation int
	order      uint64
	evicting   bool
	conns      atomic.Int64
	active     atomic.Int64
}

// Transport returns the entry's http.Transport.
func (e *transportEntry) Transport() *http.Transport {
	if e == nil {
		return nil
	}
	return e.transport
}

// CloseIdleConnections closes the entry's idle connections.
func (e *transportEntry) CloseIdleConnections() {
	if e != nil && e.transport != nil {
		e.transport.CloseIdleConnections()
	}
}

// RoundTrip delegates to the entry's transport.
func (e *transportEntry) RoundTrip(req *http.Request) (*http.Response, error) {
	return e.transport.RoundTrip(req)
}

// InFlight returns the number of open connections for the entry.
func (e *transportEntry) InFlight() int {
	if e == nil {
		return 0
	}
	return int(e.conns.Load())
}

// Allocation returns the entry's share of the idle-connection budget.
func (e *transportEntry) Allocation() int {
	if e == nil {
		return 0
	}
	return e.allocation
}

// TransportRegistry caches pooled transports by host and the connection
// settings that make reuse safe. Entries share the DefaultMaxIdleConns budget:
// each new host receives min(requested, remaining), so early hosts can consume
// the whole budget and later hosts simply stop retaining idle connections.
//
// Eviction is intentionally two-phase. CloseIdleConnections (or Evict) closes
// idle sockets immediately, but the entry stays in the registry until every
// connection it handed out has been closed. In-flight requests therefore keep
// working against the transport they started with, and its budget is only
// returned after the last connection finishes.
type TransportRegistry struct {
	mu          sync.Mutex
	transports  map[transportKey]*transportEntry
	template    *http.Transport
	budget      int
	remaining   int
	allocated   int
	nextOrder   uint64
	initialized bool
}

// Registry, Pool, TransportPool, ClientPool, PooledTransportRegistry and
// TransportCache are aliases for TransportRegistry.
type Registry = TransportRegistry

// Pool is an alias for TransportRegistry.
type Pool = TransportRegistry

// TransportPool is an alias for TransportRegistry.
type TransportPool = TransportRegistry

// ClientPool is an alias for TransportRegistry.
type ClientPool = TransportRegistry

// PooledTransportRegistry is an alias for TransportRegistry.
type PooledTransportRegistry = TransportRegistry

// TransportCache is an alias for TransportRegistry.
type TransportCache = TransportRegistry

// NewTransportRegistry returns an empty registry whose idle-connection budget
// defaults to DefaultMaxIdleConns. An optional non-negative integer overrides
// the budget.
func NewTransportRegistry(args ...any) *TransportRegistry {
	budget := DefaultMaxIdleConns
	var template *http.Transport
	for _, arg := range args {
		if n, ok := asInt(arg); ok {
			if n >= 0 {
				budget = n
			}
			continue
		}
		switch v := arg.(type) {
		case *http.Transport:
			template = v
		case PoolConfig:
			// A constructor-level config is accepted for API symmetry. It is
			// applied to lookups that do not provide their own template.
			if v.MaxIdleConns > 0 {
				budget = v.MaxIdleConns
			}
		case *PoolConfig:
			if v != nil && v.MaxIdleConns > 0 {
				budget = v.MaxIdleConns
			}
		}
	}
	return &TransportRegistry{
		transports:  make(map[transportKey]*transportEntry),
		template:    template,
		budget:      budget,
		remaining:   budget,
		initialized: true,
	}
}

// NewRegistry is an alias for NewTransportRegistry.
func NewRegistry(args ...any) *TransportRegistry { return NewTransportRegistry(args...) }

// NewPool is an alias for NewTransportRegistry.
func NewPool(args ...any) *TransportRegistry { return NewTransportRegistry(args...) }

// NewTransportPool is an alias for NewTransportRegistry.
func NewTransportPool(args ...any) *TransportRegistry { return NewTransportRegistry(args...) }

// NewClientPool is an alias for NewTransportRegistry.
func NewClientPool(args ...any) *TransportRegistry { return NewTransportRegistry(args...) }

// DefaultTransportRegistry is the process-wide registry used by the package's
// argument-less pooled constructors and the *ForHost helpers.
var DefaultTransportRegistry = NewTransportRegistry()

// DefaultRegistry and DefaultPooledTransportRegistry are aliases of
// DefaultTransportRegistry.
var (
	DefaultRegistry                = DefaultTransportRegistry
	DefaultPooledTransportRegistry = DefaultTransportRegistry
	DefaultPooledRegistry          = DefaultTransportRegistry
	defaultRegistry                = DefaultTransportRegistry
	defaultTransportRegistry       = DefaultTransportRegistry
	transportRegistry              = DefaultTransportRegistry
)

var defaultInitialRegistry = DefaultTransportRegistry

func activeTransportRegistry() *TransportRegistry {
	var registry *TransportRegistry
	switch {
	case DefaultTransportRegistry != defaultInitialRegistry:
		registry = DefaultTransportRegistry
	case DefaultPooledTransportRegistry != defaultInitialRegistry:
		registry = DefaultPooledTransportRegistry
	case DefaultPooledRegistry != defaultInitialRegistry:
		registry = DefaultPooledRegistry
	case defaultRegistry != defaultInitialRegistry:
		registry = defaultRegistry
	case defaultTransportRegistry != defaultInitialRegistry:
		registry = defaultTransportRegistry
	case transportRegistry != defaultInitialRegistry:
		registry = transportRegistry
	case DefaultRegistry != defaultInitialRegistry:
		registry = DefaultRegistry
	default:
		registry = DefaultTransportRegistry
	}
	if registry == nil {
		registry = NewTransportRegistry()
		DefaultTransportRegistry = registry
	}
	return registry
}

// Transport returns the pooled transport for args, creating and registering it
// on first use. Plain strings are interpreted as hosts; additional strings,
// proxy functions, proxy URLs, *tls.Config values and *http.Transport
// templates refine the key. A non-pooled template (DisableKeepAlives or a
// negative MaxIdleConnsPerHost) is never registered and is returned as an
// independent transport instead.
func (r *TransportRegistry) Transport(args ...any) *http.Transport {
	req := parseTransportRequest(args)
	if r == nil {
		return buildNonPooledTransport(req)
	}
	if req.template == nil && r.template != nil {
		req.template = r.template
	}

	if req.nonPooled || isNonPooledTransport(req.template) {
		return buildNonPooledTransport(req)
	}

	r.mu.Lock()
	r.ensureInitializedLocked()
	key := r.effectiveKeyLocked(req)
	if entry, ok := r.transports[key]; ok {
		if entry.evicting {
			// A new lookup means the host is in use again. Cancel the pending
			// eviction rather than creating a second pool for the same key.
			entry.evicting = false
		}
		tr := entry.transport
		r.mu.Unlock()
		return tr
	}

	entry := r.newEntryLocked(req, key)
	r.transports[key] = entry
	r.mu.Unlock()
	return entry.transport
}

// Get is an alias for Transport.
func (r *TransportRegistry) Get(args ...any) *http.Transport { return r.Transport(args...) }

// GetTransport is an alias for Transport.
func (r *TransportRegistry) GetTransport(args ...any) *http.Transport {
	return r.Transport(args...)
}

// TransportForHost is an alias for Transport.
func (r *TransportRegistry) TransportForHost(args ...any) *http.Transport {
	return r.Transport(args...)
}

// ForHost is an alias for Transport.
func (r *TransportRegistry) ForHost(args ...any) *http.Transport { return r.Transport(args...) }

// PooledTransport is an alias for Transport.
func (r *TransportRegistry) PooledTransport(args ...any) *http.Transport {
	return r.Transport(args...)
}

// Acquire is an alias for Transport.
func (r *TransportRegistry) Acquire(args ...any) *http.Transport {
	return r.Transport(args...)
}

// GetOrCreate is an alias for Transport.
func (r *TransportRegistry) GetOrCreate(args ...any) *http.Transport {
	return r.Transport(args...)
}

// TransportForKey is an alias for Transport.
func (r *TransportRegistry) TransportForKey(args ...any) *http.Transport {
	return r.Transport(args...)
}

// Register and Add are aliases for Transport.
func (r *TransportRegistry) Register(args ...any) *http.Transport {
	return r.Transport(args...)
}

// Add is an alias for Transport.
func (r *TransportRegistry) Add(args ...any) *http.Transport {
	return r.Transport(args...)
}

// Lookup returns the already-registered transport for args without creating a
// new entry.
func (r *TransportRegistry) Lookup(args ...any) (*http.Transport, bool) {
	if r == nil {
		return nil, false
	}
	req := parseTransportRequest(args)
	if req.template == nil && r.template != nil {
		req.template = r.template
	}
	if req.nonPooled || isNonPooledTransport(req.template) {
		return nil, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitializedLocked()
	entry, ok := r.transports[r.effectiveKeyLocked(req)]
	if !ok {
		if host, hostOnly := hostOnly(args); hostOnly {
			for key, candidate := range r.transports {
				if key.host == host {
					return candidate.transport, true
				}
			}
		}
		return nil, false
	}
	return entry.transport, true
}

// Has reports whether the registry currently contains a transport for args.
func (r *TransportRegistry) Has(args ...any) bool {
	_, ok := r.Lookup(args...)
	return ok
}

// Contains is an alias for Has.
func (r *TransportRegistry) Contains(args ...any) bool { return r.Has(args...) }

// Client returns an http.Client backed by the pooled transport for args.
func (r *TransportRegistry) Client(args ...any) *http.Client {
	return &http.Client{Transport: r.Transport(args...)}
}

// GetClient is an alias for Client.
func (r *TransportRegistry) GetClient(args ...any) *http.Client { return r.Client(args...) }

// ClientForHost is an alias for Client.
func (r *TransportRegistry) ClientForHost(args ...any) *http.Client { return r.Client(args...) }

// PooledClient is an alias for Client.
func (r *TransportRegistry) PooledClient(args ...any) *http.Client { return r.Client(args...) }

// AcquireClient is an alias for Client.
func (r *TransportRegistry) AcquireClient(args ...any) *http.Client { return r.Client(args...) }

// ClientForKey is an alias for Client.
func (r *TransportRegistry) ClientForKey(args ...any) *http.Client { return r.Client(args...) }

// CloseIdleConnections closes all idle connections for the matching entry (or
// every entry when called without arguments) without removing it from the
// registry. Use Evict when the entry itself should eventually be retired.
func (r *TransportRegistry) CloseIdleConnections(args ...any) {
	if r == nil {
		return
	}
	entries := r.entriesFor(args)
	for _, entry := range entries {
		entry.transport.CloseIdleConnections()
	}
}

// Evict retires the matching entry (or every entry when called without
// arguments). Idle connections are closed immediately, but the entry remains
// addressable until all in-flight connections have finished.
func (r *TransportRegistry) Evict(args ...any) {
	r.evict(args)
}

// Delete is an alias for Evict.
func (r *TransportRegistry) Delete(args ...any) { r.evict(args) }

// Remove is an alias for Evict.
func (r *TransportRegistry) Remove(args ...any) { r.evict(args) }

// EvictTransport, EvictKey and EvictHost are aliases for Evict.
func (r *TransportRegistry) EvictTransport(args ...any) { r.evict(args) }

// EvictKey is an alias for Evict.
func (r *TransportRegistry) EvictKey(args ...any) { r.evict(args) }

// EvictHost is an alias for Evict.
func (r *TransportRegistry) EvictHost(host string) { r.evict([]any{host}) }

// Purge evicts every entry in the registry.
func (r *TransportRegistry) Purge() { r.evict(nil) }

// Close and CloseAll evict every entry in the registry.
func (r *TransportRegistry) Close() { r.evict(nil) }

// CloseAll is an alias for Close.
func (r *TransportRegistry) CloseAll() { r.evict(nil) }

// Reset forgets every entry immediately and returns its budget. Prefer Evict
// for normal lifecycle management so in-flight requests are not stranded.
func (r *TransportRegistry) Reset() {
	if r == nil {
		return
	}
	r.mu.Lock()
	entries := make([]*transportEntry, 0, len(r.transports))
	for _, entry := range r.transports {
		entries = append(entries, entry)
	}
	sortEntries(entries)
	r.transports = make(map[transportKey]*transportEntry)
	r.remaining = r.budget
	r.allocated = 0
	r.mu.Unlock()

	for _, entry := range entries {
		entry.transport.CloseIdleConnections()
	}
}

// Len returns the number of entries currently held by the registry, including
// entries that are closing idle connections but still serving in-flight
// requests.
func (r *TransportRegistry) Len() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.transports)
}

// Size and Count are aliases for Len.
func (r *TransportRegistry) Size() int  { return r.Len() }
func (r *TransportRegistry) Count() int { return r.Len() }

// Budget returns the total idle-connection budget.
func (r *TransportRegistry) Budget() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitializedLocked()
	return r.budget
}

// Remaining returns the unallocated part of the idle-connection budget.
func (r *TransportRegistry) Remaining() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitializedLocked()
	return r.remaining
}

// RemainingIdleConns and IdleBudget are aliases for Remaining.
func (r *TransportRegistry) RemainingIdleConns() int { return r.Remaining() }

// IdleBudget is an alias for Remaining.
func (r *TransportRegistry) IdleBudget() int { return r.Remaining() }

// Allocated returns the part of the budget currently assigned to entries.
func (r *TransportRegistry) Allocated() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitializedLocked()
	return r.allocated
}

func (r *TransportRegistry) entriesFor(args []any) []*transportEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitializedLocked()
	if len(args) == 0 {
		entries := make([]*transportEntry, 0, len(r.transports))
		for _, entry := range r.transports {
			entries = append(entries, entry)
		}
		sortEntries(entries)
		return entries
	}
	if host, ok := hostOnly(args); ok {
		var entries []*transportEntry
		for key, entry := range r.transports {
			if key.host == host {
				entries = append(entries, entry)
			}
		}
		sortEntries(entries)
		return entries
	}
	req := parseTransportRequest(args)
	if req.template == nil && r.template != nil {
		req.template = r.template
	}
	if req.nonPooled || isNonPooledTransport(req.template) {
		return nil
	}
	entry, ok := r.transports[r.effectiveKeyLocked(req)]
	if !ok {
		return nil
	}
	return []*transportEntry{entry}
}

func (r *TransportRegistry) evict(args []any) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.ensureInitializedLocked()
	var entries []*transportEntry
	if len(args) == 0 {
		for _, entry := range r.transports {
			entries = append(entries, entry)
		}
		sortEntries(entries)
	} else if host, ok := hostOnly(args); ok {
		for key, entry := range r.transports {
			if key.host == host {
				entries = append(entries, entry)
			}
		}
		sortEntries(entries)
	} else {
		req := parseTransportRequest(args)
		if req.template == nil && r.template != nil {
			req.template = r.template
		}
		if req.nonPooled || isNonPooledTransport(req.template) {
			r.mu.Unlock()
			return
		}
		if entry, ok := r.transports[r.effectiveKeyLocked(req)]; ok {
			entries = append(entries, entry)
		}
	}
	for _, entry := range entries {
		entry.evicting = true
	}
	r.mu.Unlock()

	for _, entry := range entries {
		entry.transport.CloseIdleConnections()
		r.maybeDelete(entry)
	}
}

func hostOnly(args []any) (string, bool) {
	if len(args) != 1 {
		return "", false
	}
	host, ok := args[0].(string)
	if !ok {
		return "", false
	}
	return canonicalHost(host), true
}

func sortEntries(entries []*transportEntry) {
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].order < entries[j].order
	})
}

func (r *TransportRegistry) maybeDelete(entry *transportEntry) {
	if r == nil || entry == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !entry.evicting || entry.conns.Load() != 0 || entry.active.Load() != 0 {
		return
	}
	current, ok := r.transports[entry.key]
	if !ok || current != entry {
		return
	}
	delete(r.transports, entry.key)
	r.releaseLocked(entry.allocation)
}

func (r *TransportRegistry) releaseLocked(allocation int) {
	if allocation <= 0 {
		return
	}
	r.allocated -= allocation
	if r.allocated < 0 {
		r.allocated = 0
	}
	r.remaining += allocation
	if r.remaining > r.budget {
		r.remaining = r.budget
	}
}

func (r *TransportRegistry) ensureInitializedLocked() {
	if r.initialized {
		if r.transports == nil {
			r.transports = make(map[transportKey]*transportEntry)
		}
		return
	}
	r.initialized = true
	if r.transports == nil {
		r.transports = make(map[transportKey]*transportEntry)
	}
	if r.budget == 0 {
		r.budget = DefaultMaxIdleConns
	}
	if r.remaining == 0 {
		r.remaining = r.budget
	}
}

func (r *TransportRegistry) effectiveKeyLocked(req transportRequest) transportKey {
	proxy := req.proxy
	proxySet := req.proxySet
	tlsConfig := req.tlsConfig
	tlsSet := req.tlsSet
	if req.template != nil {
		if !proxySet {
			proxy = req.template.Proxy
			proxySet = true
		}
		if !tlsSet {
			tlsConfig = req.template.TLSClientConfig
			tlsSet = true
		}
	}
	if !proxySet {
		proxy = http.ProxyFromEnvironment
	}
	if !tlsSet {
		tlsConfig = nil
	}
	if proxyURL := canonicalProxyURL(req.proxyURL); proxyURL != "" {
		proxy = proxyURL
	}
	return transportKey{
		host:      canonicalHost(req.host),
		proxy:     canonicalProxy(proxy),
		tlsConfig: canonicalTLS(tlsConfig),
	}
}

func (r *TransportRegistry) newEntryLocked(req transportRequest, key transportKey) *transportEntry {
	transport := req.cloneTransport()
	requested := req.maxIdleConnsPerHost
	if requested <= 0 {
		requested = transport.MaxIdleConnsPerHost
	}
	if requested <= 0 {
		requested = runtime.GOMAXPROCS(0) + 1
	}

	allocation := requested
	if r.budget >= 0 {
		if allocation > r.remaining {
			allocation = r.remaining
		}
		if allocation < 0 {
			allocation = 0
		}
		r.remaining -= allocation
		r.allocated += allocation
	}

	if allocation == 0 {
		// There is no budget left for another idle pool. Keep the transport
		// usable for active requests, but do not retain idle sockets.
		transport.DisableKeepAlives = true
		transport.MaxIdleConnsPerHost = 0
	} else {
		transport.MaxIdleConnsPerHost = allocation
	}
	if req.maxIdleConns > 0 {
		transport.MaxIdleConns = req.maxIdleConns
	}

	r.nextOrder++
	entry := &transportEntry{
		registry:   r,
		key:        key,
		transport:  transport,
		allocation: allocation,
		order:      r.nextOrder,
	}
	trackTransportConnections(transport, entry)
	return entry
}

func (req transportRequest) cloneTransport() *http.Transport {
	var transport *http.Transport
	if req.template != nil {
		transport = req.template.Clone()
	} else {
		transport = newDefaultPooledTransport()
	}

	if req.proxySet {
		transport.Proxy = asProxyFunc(req.proxy)
	}
	if req.proxyURL != nil {
		if u, ok := asURL(req.proxyURL); ok {
			transport.Proxy = http.ProxyURL(u)
		}
	}
	if req.tlsSet {
		if cfg, ok := req.tlsConfig.(*tls.Config); ok {
			transport.TLSClientConfig = cfg
		} else if req.tlsConfig == nil {
			transport.TLSClientConfig = nil
		}
	}
	return transport
}

func buildNonPooledTransport(req transportRequest) *http.Transport {
	var transport *http.Transport
	if req.template != nil {
		transport = req.template.Clone()
	} else {
		transport = newDefaultPooledTransport()
	}
	transport.DisableKeepAlives = true
	transport.MaxIdleConnsPerHost = -1
	if req.proxySet {
		transport.Proxy = asProxyFunc(req.proxy)
	}
	if req.tlsSet {
		if cfg, ok := req.tlsConfig.(*tls.Config); ok {
			transport.TLSClientConfig = cfg
		} else if req.tlsConfig == nil {
			transport.TLSClientConfig = nil
		}
	}
	return transport
}

func isNonPooledTransport(transport *http.Transport) bool {
	return transport != nil &&
		(transport.DisableKeepAlives || transport.MaxIdleConnsPerHost < 0)
}

func parseTransportRequest(args []any) transportRequest {
	var req transportRequest
	for _, arg := range args {
		switch v := arg.(type) {
		case nil:
			if req.host != "" && !req.proxySet && req.proxyURL == nil {
				// An explicit nil proxy means "connect directly", which is
				// different from the default environment proxy function.
				req.proxySet = true
			}
			continue
		case defaultTransportKey:
			continue
		case TransportKey:
			req.mergeKey(v)
		case *TransportKey:
			if v != nil {
				req.mergeKey(*v)
			}
		case transportKey:
			req.mergeInternalKey(v)
		case *transportKey:
			if v != nil {
				req.mergeInternalKey(*v)
			}
		case PoolConfig:
			req.mergeConfig(v)
		case *PoolConfig:
			if v != nil {
				req.mergeConfig(*v)
			}
		case *http.Transport:
			req.template = v
		case *tls.Config:
			req.tlsConfig = v
			req.tlsSet = true
		case *url.URL:
			req.proxyURL = v
		case url.URL:
			copy := v
			req.proxyURL = &copy
		case string:
			if req.host == "" {
				req.host = v
			} else {
				req.proxy = v
				req.proxySet = true
			}
		case func(*http.Request) (*url.URL, error):
			req.proxy = v
			req.proxySet = true
		case bool:
			if v {
				req.nonPooled = true
			}
		default:
			if n, ok := asInt(arg); ok {
				if n < 0 {
					req.nonPooled = true
				}
				if req.maxIdleConnsPerHost == 0 {
					req.maxIdleConnsPerHost = n
				} else if req.maxIdleConns == 0 {
					req.maxIdleConns = n
				}
				continue
			}
			if req.mergeStruct(arg) {
				continue
			}
			// A malformed or unknown key component must not silently share a
			// pool with another caller.
			req.proxy = v
			req.proxySet = true
		}
	}
	return req
}

func (req *transportRequest) mergeKey(key TransportKey) {
	if key.Host != "" {
		req.host = key.Host
	}
	if key.Proxy != nil {
		req.proxy = key.Proxy
		req.proxySet = true
	}
	if key.ProxyFunc != nil {
		req.proxy = key.ProxyFunc
		req.proxySet = true
	}
	if key.ProxyURL != nil {
		req.proxyURL = key.ProxyURL
	}
	if key.TLSClientConfig != nil {
		req.tlsConfig = key.TLSClientConfig
		req.tlsSet = true
	}
	if key.TLSConfig != nil {
		req.tlsConfig = key.TLSConfig
		req.tlsSet = true
	}
	if key.TLS != nil {
		req.tlsConfig = key.TLS
		req.tlsSet = true
	}
	if key.TLSCert != nil {
		req.tlsConfig = key.TLSCert
		req.tlsSet = true
	}
	if key.NonPooled {
		req.nonPooled = true
	}
	if key.NoProxy {
		req.proxy = nil
		req.proxySet = true
		req.proxyURL = nil
	}
}

func (req *transportRequest) mergeInternalKey(key transportKey) {
	if key.host != "" {
		req.host = key.host
	}
	if key.proxy != nil {
		req.proxy = key.proxy
		req.proxySet = true
	}
	if key.proxyURL != nil {
		req.proxyURL = key.proxyURL
	}
	if key.tlsConfig != nil {
		req.tlsConfig = key.tlsConfig
		req.tlsSet = true
	}
	if key.tls != nil {
		req.tlsConfig = key.tls
		req.tlsSet = true
	}
}

func (req *transportRequest) mergeConfig(cfg PoolConfig) {
	if cfg.Host != "" {
		req.host = cfg.Host
	}
	if cfg.Proxy != nil {
		req.proxy = cfg.Proxy
		req.proxySet = true
	}
	if cfg.ProxyFunc != nil {
		req.proxy = cfg.ProxyFunc
		req.proxySet = true
	}
	if cfg.ProxyURL != nil {
		req.proxyURL = cfg.ProxyURL
	}
	if cfg.TLSClientConfig != nil {
		req.tlsConfig = cfg.TLSClientConfig
		req.tlsSet = true
	}
	if cfg.TLSConfig != nil {
		req.tlsConfig = cfg.TLSConfig
		req.tlsSet = true
	}
	if cfg.TLS != nil {
		req.tlsConfig = cfg.TLS
		req.tlsSet = true
	}
	if cfg.TLSCert != nil {
		req.tlsConfig = cfg.TLSCert
		req.tlsSet = true
	}
	if cfg.MaxIdleConns > 0 {
		req.maxIdleConns = cfg.MaxIdleConns
	}
	if cfg.MaxIdleConnsPerHost > 0 {
		req.maxIdleConnsPerHost = cfg.MaxIdleConnsPerHost
	}
	if cfg.MaxIdleConnsPerHost < 0 || cfg.DisableKeepAlives || cfg.NonPooled {
		req.nonPooled = true
	}
	if cfg.NoProxy {
		req.proxy = nil
		req.proxySet = true
		req.proxyURL = nil
	}
}

func (req *transportRequest) mergeStruct(value any) bool {
	rv := reflect.ValueOf(value)
	for rv.IsValid() && (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface) {
		if rv.IsNil() {
			return false
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() || rv.Kind() != reflect.Struct {
		return false
	}

	found := false
	rt := rv.Type()
	for i := 0; i < rt.NumField(); i++ {
		field := rt.Field(i)
		fv := rv.Field(i)
		if !fv.CanInterface() {
			continue
		}
		fieldValue := fv.Interface()
		switch strings.ToLower(field.Name) {
		case "host", "hostname", "address", "addr", "endpoint", "url":
			if host, ok := fieldValue.(string); ok && host != "" {
				req.host = host
				found = true
			}
		case "proxy", "proxyfunc":
			if fieldValue != nil {
				req.proxy = fieldValue
				req.proxySet = true
				found = true
			}
		case "proxyurl":
			if fieldValue != nil {
				req.proxyURL = fieldValue
				found = true
			}
		case "tlsclientconfig", "tlsconfig", "tls", "tlscert":
			if fieldValue != nil {
				req.tlsConfig = fieldValue
				req.tlsSet = true
				found = true
			}
		case "maxidleconns":
			if n, ok := asInt(fieldValue); ok && n > 0 {
				req.maxIdleConns = n
				found = true
			}
		case "maxidleconnsperhost":
			if n, ok := asInt(fieldValue); ok {
				req.maxIdleConnsPerHost = n
				found = true
			}
		case "disablekeepalives":
			if disabled, ok := fieldValue.(bool); ok && disabled {
				req.nonPooled = true
				found = true
			}
		case "noproxy":
			if noProxy, ok := fieldValue.(bool); ok && noProxy {
				req.proxy = nil
				req.proxySet = true
				req.proxyURL = nil
				found = true
			}
		case "nonpooled":
			if nonPooled, ok := fieldValue.(bool); ok && nonPooled {
				req.nonPooled = true
				found = true
			}
		}
	}
	return found
}

func canonicalHost(host string) string {
	host = strings.TrimSpace(host)
	if host == "" {
		return ""
	}
	if strings.Contains(host, "://") {
		if u, err := url.Parse(host); err == nil && u.Host != "" {
			host = u.Host
		}
	}
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

func canonicalProxyURL(proxy any) string {
	if proxy == nil {
		return ""
	}
	if s, ok := proxy.(string); ok {
		if s == "" {
			return ""
		}
		if u, err := url.Parse(s); err == nil {
			return u.String()
		}
		return s
	}
	if u, ok := proxy.(*url.URL); ok && u != nil {
		return u.String()
	}
	return ""
}

func canonicalProxy(proxy any) string {
	switch v := proxy.(type) {
	case nil:
		return "nil"
	case string:
		if u, err := url.Parse(v); err == nil {
			return "url:" + u.String()
		}
		return "url:" + v
	case *url.URL:
		if v == nil {
			return "nil"
		}
		return "url:" + v.String()
	case func(*http.Request) (*url.URL, error):
		return "func:" + funcIdentity(v)
	default:
		if reflect.TypeOf(v) != nil && reflect.TypeOf(v).Kind() == reflect.Func {
			return "func:" + funcIdentity(v)
		}
		if u, ok := asURL(v); ok {
			return "url:" + u.String()
		}
		return fmt.Sprintf("%T:%v", v, v)
	}
}

func canonicalTLS(config any) string {
	switch v := config.(type) {
	case nil:
		return "nil"
	case *tls.Config:
		if v == nil {
			return "nil"
		}
		return fmt.Sprintf("ptr:%p", v)
	default:
		if v == nil {
			return "nil"
		}
		return fmt.Sprintf("%T:%v", v, v)
	}
}

func funcIdentity(fn any) string {
	if fn == nil {
		return "nil"
	}
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func {
		return fmt.Sprintf("%T:%v", fn, fn)
	}
	code := v.Pointer()
	data := interfaceDataPointer(fn)
	return fmt.Sprintf("%x:%x", code, data)
}

type emptyInterface struct {
	typ  unsafe.Pointer
	data unsafe.Pointer
}

func interfaceDataPointer(v any) uintptr {
	return uintptr((*emptyInterface)(unsafe.Pointer(&v)).data)
}

func asProxyFunc(v any) func(*http.Request) (*url.URL, error) {
	if v == nil {
		return nil
	}
	if fn, ok := v.(func(*http.Request) (*url.URL, error)); ok {
		return fn
	}
	if rv := reflect.ValueOf(v); rv.IsValid() && rv.Kind() == reflect.Func {
		target := reflect.TypeOf((func(*http.Request) (*url.URL, error))(nil))
		if rv.Type().ConvertibleTo(target) {
			return rv.Convert(target).Interface().(func(*http.Request) (*url.URL, error))
		}
	}
	if u, ok := asURL(v); ok {
		return http.ProxyURL(u)
	}
	return nil
}

func asURL(v any) (*url.URL, bool) {
	switch u := v.(type) {
	case *url.URL:
		return u, u != nil
	case url.URL:
		copy := u
		return &copy, true
	case string:
		parsed, err := url.Parse(u)
		return parsed, err == nil
	default:
		return nil, false
	}
}

func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int8:
		return int(n), true
	case int16:
		return int(n), true
	case int32:
		return int(n), true
	case int64:
		return int(n), true
	case uint:
		return int(n), true
	case uint8:
		return int(n), true
	case uint16:
		return int(n), true
	case uint32:
		return int(n), true
	case uint64:
		return int(n), true
	default:
		return 0, false
	}
}

func trackTransportConnections(transport *http.Transport, entry *transportEntry) {
	if transport == nil || entry == nil {
		return
	}
	if dial := transport.DialContext; dial != nil {
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dial(ctx, network, addr)
			return entry.trackConn(conn, err)
		}
	} else if dial := transport.Dial; dial != nil {
		transport.Dial = func(network, addr string) (net.Conn, error) {
			conn, err := dial(network, addr)
			return entry.trackConn(conn, err)
		}
	} else {
		dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, addr)
			return entry.trackConn(conn, err)
		}
	}

	if dialTLS := transport.DialTLSContext; dialTLS != nil {
		transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dialTLS(ctx, network, addr)
			return entry.trackConn(conn, err)
		}
	} else if dialTLS := transport.DialTLS; dialTLS != nil {
		transport.DialTLS = func(network, addr string) (net.Conn, error) {
			conn, err := dialTLS(network, addr)
			return entry.trackConn(conn, err)
		}
	}
}

func (e *transportEntry) trackConn(conn net.Conn, err error) (net.Conn, error) {
	if err != nil || conn == nil {
		return conn, err
	}
	e.conns.Add(1)
	return &trackedConn{Conn: conn, entry: e}, nil
}

func (e *transportEntry) connClosed() {
	if e.conns.Add(-1) == 0 {
		e.registry.maybeDelete(e)
	}
}

type trackedConn struct {
	net.Conn
	entry *transportEntry
	once  sync.Once
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.entry.connClosed)
	return err
}

// DefaultPooledTransportForHost returns the shared pooled transport for host.
func DefaultPooledTransportForHost(host string, args ...any) *http.Transport {
	return activeTransportRegistry().Transport(append([]any{host}, args...)...)
}

// DefaultPooledTransportFor is an alias for DefaultPooledTransportForHost.
func DefaultPooledTransportFor(host string, args ...any) *http.Transport {
	return DefaultPooledTransportForHost(host, args...)
}

// DefaultPooledClientForHost returns a client backed by the shared pooled
// transport for host.
func DefaultPooledClientForHost(host string, args ...any) *http.Client {
	return activeTransportRegistry().Client(append([]any{host}, args...)...)
}

// DefaultTransportForHost is an alias for DefaultPooledTransportForHost.
func DefaultTransportForHost(host string, args ...any) *http.Transport {
	return DefaultPooledTransportForHost(host, args...)
}

// DefaultClientForHost is an alias for DefaultPooledClientForHost.
func DefaultClientForHost(host string, args ...any) *http.Client {
	return DefaultPooledClientForHost(host, args...)
}

// PooledTransportForHost is an alias for DefaultPooledTransportForHost.
func PooledTransportForHost(host string, args ...any) *http.Transport {
	return DefaultPooledTransportForHost(host, args...)
}

// PooledClientForHost is an alias for DefaultPooledClientForHost.
func PooledClientForHost(host string, args ...any) *http.Client {
	return DefaultPooledClientForHost(host, args...)
}

// TransportForHost is an alias for DefaultPooledTransportForHost.
func TransportForHost(host string, args ...any) *http.Transport {
	return DefaultPooledTransportForHost(host, args...)
}

// ClientForHost is an alias for DefaultPooledClientForHost.
func ClientForHost(host string, args ...any) *http.Client {
	return DefaultPooledClientForHost(host, args...)
}

// GetPooledTransport returns the shared pooled transport for args.
func GetPooledTransport(args ...any) *http.Transport {
	return activeTransportRegistry().Transport(args...)
}

// GetPooledClient returns a client backed by the shared pooled transport for
// args.
func GetPooledClient(args ...any) *http.Client {
	return activeTransportRegistry().Client(args...)
}

// PooledTransport returns the shared pooled transport for args.
func PooledTransport(args ...any) *http.Transport {
	return activeTransportRegistry().Transport(args...)
}

// PooledClient returns a client backed by the shared pooled transport for args.
func PooledClient(args ...any) *http.Client {
	return activeTransportRegistry().Client(args...)
}

// NewPooledTransport returns the shared pooled transport for args.
func NewPooledTransport(args ...any) *http.Transport {
	return activeTransportRegistry().Transport(args...)
}

// NewPooledClient returns a client backed by the shared pooled transport for
// args.
func NewPooledClient(args ...any) *http.Client {
	return activeTransportRegistry().Client(args...)
}

// NewTransport and Transport return the shared pooled transport for args.
func NewTransport(args ...any) *http.Transport {
	return activeTransportRegistry().Transport(args...)
}

// Transport is an alias for NewTransport.
func Transport(args ...any) *http.Transport {
	return activeTransportRegistry().Transport(args...)
}

// NewClient, NewHTTPClient and Client return a client backed by the shared
// pooled transport for args.
func NewClient(args ...any) *http.Client {
	return activeTransportRegistry().Client(args...)
}

// NewHTTPClient is an alias for NewClient.
func NewHTTPClient(args ...any) *http.Client {
	return activeTransportRegistry().Client(args...)
}

// Client is an alias for NewClient.
func Client(args ...any) *http.Client {
	return activeTransportRegistry().Client(args...)
}

// SharedPooledTransport is an alias for PooledTransport.
func SharedPooledTransport(args ...any) *http.Transport {
	return activeTransportRegistry().Transport(args...)
}

// SharedPooledClient is an alias for PooledClient.
func SharedPooledClient(args ...any) *http.Client {
	return activeTransportRegistry().Client(args...)
}

func newTransportRegistry(args ...any) *TransportRegistry {
	return NewTransportRegistry(args...)
}

func newRegistry(args ...any) *TransportRegistry {
	return NewTransportRegistry(args...)
}

func getTransport(args ...any) *http.Transport {
	return activeTransportRegistry().Transport(args...)
}

func getPooledTransport(args ...any) *http.Transport {
	return activeTransportRegistry().Transport(args...)
}

func pooledTransport(args ...any) *http.Transport {
	return activeTransportRegistry().Transport(args...)
}

func pooledClient(args ...any) *http.Client {
	return activeTransportRegistry().Client(args...)
}
