// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: MPL-2.0

package cleanhttp

import (
	"net"
	"net/http"
	"runtime"
	"time"
)

// DefaultTransport returns a new http.Transport with similar default values to
// http.DefaultTransport, but with idle connections and keepalives disabled.
func DefaultTransport() *http.Transport {
	// Build this directly instead of going through the registry: callers of
	// DefaultTransport deliberately disable pooling, and mutating a shared
	// pooled transport into a non-pooled one would poison every other caller.
	transport := newDefaultPooledTransport()
	transport.DisableKeepAlives = true
	transport.MaxIdleConnsPerHost = -1
	return transport
}

// DefaultPooledTransport returns a pooled http.Transport with similar default
// values to http.DefaultTransport. Without arguments it returns the process
// wide default pooled transport; with arguments it returns the transport for
// the supplied registry key (host, proxy, TLS configuration, and so on).
//
// Pooled transports are shared and must not be used for transient transports
// unless they are explicitly evicted; idle connections are otherwise kept for
// reuse and can leak file descriptors over time.
func DefaultPooledTransport(args ...any) *http.Transport {
	if len(args) == 0 {
		return activeTransportRegistry().Transport(defaultTransportKey{})
	}
	return activeTransportRegistry().Transport(args...)
}

// newDefaultPooledTransport returns a fresh transport with the package's
// default pooled settings. It does not consult or mutate the registry.
func newDefaultPooledTransport() *http.Transport {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
			DualStack: true, //nolint:staticcheck
		}).DialContext,
		MaxIdleConns:          defaultMaxIdleConns,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     true,
		MaxIdleConnsPerHost:   runtime.GOMAXPROCS(0) + 1,
	}
	return transport
}

// DefaultClient returns a new http.Client with similar default values to
// http.Client, but with a non-shared Transport, idle connections disabled, and
// keepalives disabled.
func DefaultClient() *http.Client {
	return &http.Client{
		Transport: DefaultTransport(),
	}
}

// DefaultPooledClient returns a new http.Client with similar default values to
// http.Client, but with a shared Transport. The transport is reused per
// registry key; without arguments it is the process wide default pooled
// transport, which is also addressable through DefaultPooledTransport.
func DefaultPooledClient(args ...any) *http.Client {
	if len(args) == 0 {
		return &http.Client{Transport: DefaultPooledTransport()}
	}
	return &http.Client{
		Transport: DefaultPooledTransport(args...),
	}
}
