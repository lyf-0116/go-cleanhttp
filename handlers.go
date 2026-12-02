// Copyright IBM Corp. 2015, 2025
// SPDX-License-Identifier: MPL-2.0

package cleanhttp

import (
	"net/http"
	"strings"
	"unicode"
)

// HandlerInput provides input options to cleanhttp's handlers
type HandlerInput struct {
	ErrStatus int
}

// PrintablePathCheckHandler is a middleware that ensures the request path
// contains only printable runes.
//
// The error status is resolved once, into a local value, so a HandlerInput can
// be shared by multiple handlers and requests without being mutated. A nil
// input or a zero ErrStatus defaults to http.StatusBadRequest. A rejected
// request receives exactly one status write.
func PrintablePathCheckHandler(next http.Handler, input *HandlerInput) http.Handler {
	errStatus := http.StatusBadRequest
	if input != nil && input.ErrStatus != 0 {
		errStatus = input.ErrStatus
	}
	// Keep WriteHeader from panicking on values outside the HTTP status range.
	if errStatus < 100 || errStatus > 999 {
		errStatus = http.StatusBadRequest
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r == nil || r.URL == nil {
			w.WriteHeader(errStatus)
			return
		}

		// Check URL path for non-printable characters
		idx := strings.IndexFunc(r.URL.Path, func(c rune) bool {
			return !unicode.IsPrint(c)
		})

		if idx != -1 {
			w.WriteHeader(errStatus)
			return
		}

		if next != nil {
			next.ServeHTTP(w, r)
		}
	})
}
