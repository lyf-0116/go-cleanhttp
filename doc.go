// Copyright IBM Corp. 2015, 2025
// SPDX-License-Identifier: MPL-2.0

// Package cleanhttp offers convenience utilities for acquiring "clean"
// http.Transport and http.Client structs.
//
// Values set on http.DefaultClient and http.DefaultTransport affect all
// callers. This can have detrimental effects, especially in TLS contexts,
// where client or root certificates set to talk to multiple endpoints can end
// up displacing each other, leading to hard-to-debug issues. This package
// provides non-shared http.Client and http.Transport structs to ensure that
// the configuration will not be overwritten by other parts of the application
// or dependencies. DefaultClient, DefaultTransport, and the clients and
// transports they construct remain non-shared: every call returns an
// independent value with idle connections disabled.
//
// The DefaultClient and DefaultTransport functions disable idle connections
// and keepalives. Without ensuring that idle connections are closed before
// garbage collection, short-term clients/transports can leak file descriptors,
// eventually leading to "too many open files" errors. If you will be
// connecting to the same hosts repeatedly from the same client, you can use
// DefaultPooledClient to receive a client that has connection pooling
// semantics similar to http.DefaultClient.
//
// Pooled transports and clients obtained from TransportRegistry (including
// DefaultPooledTransport, DefaultPooledClient, and the *ForHost helpers) are
// shared by registry key. The key includes the host plus the proxy and
// TLSClientConfig, so callers reaching different hosts or using different
// proxies or client certificates never reuse one another's connections or
// handshakes. Entries draw their MaxIdleConnsPerHost from the registry's
// DefaultMaxIdleConns budget, and an entry is only retired after its in-flight
// connections finish.
package cleanhttp
