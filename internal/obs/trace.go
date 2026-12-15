package obs

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"regexp"
)

type traceKey uint8

const (
	traceIDKey traceKey = iota
	traceparentKey
)

var traceparentPattern = regexp.MustCompile(`^00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$`)

func WrapHTTP(h http.Handler, operation string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parent := r.Header.Get("traceparent")
		parts := traceparentPattern.FindStringSubmatch(parent)
		if parts == nil || parts[1] == "00000000000000000000000000000000" || parts[2] == "0000000000000000" {
			var id [24]byte
			rand.Read(id[:])
			parent = fmt.Sprintf("00-%x-%x-01", id[:16], id[16:])
		}
		ctx := context.WithValue(r.Context(), traceIDKey, parent[3:35])
		ctx = context.WithValue(ctx, traceparentKey, parent)
		w.Header().Set("traceparent", parent)
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}

func TraceID(ctx context.Context) string {
	id, _ := ctx.Value(traceIDKey).(string)
	return id
}

func InjectTraceparent(ctx context.Context, hdr http.Header) {
	if parent, ok := ctx.Value(traceparentKey).(string); ok {
		hdr.Set("traceparent", parent)
	}
}
