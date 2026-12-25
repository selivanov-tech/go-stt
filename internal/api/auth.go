package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/selivanov-tech/go-stt/internal/limit"
)

// unauthorizedDrainTimeout bounds how long a refused client may go on sending.
var unauthorizedDrainTimeout = 10 * time.Second

type consumerKey struct{}

// authenticate lets a request through only with the token of a known consumer. With no
// tokens configured there is no check.
func (s *Server) authenticate(next http.Handler) http.Handler {
	if s.cfg.Tokens.Len() == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		consumer, ok := s.cfg.Tokens.Consumer(r.Header.Values("Authorization"))
		if !ok {
			slog.Warn("request refused", "reason", "unauthorized")
			refuseUnauthorized(w, r)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), consumerKey{}, consumer)))
	})
}

// refuseUnauthorized answers before it reads the body. Then it throws the body away for
// a short time: a client still sending audio could otherwise see a broken connection
// instead of the 401.
func refuseUnauthorized(w http.ResponseWriter, r *http.Request) {
	const answer = `{"error":"a valid bearer token is required"}` + "\n"

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(unauthorizedDrainTimeout))
	_ = rc.SetWriteDeadline(time.Now().Add(unauthorizedDrainTimeout))

	h := w.Header()
	h.Set("WWW-Authenticate", "Bearer")
	h.Set("Connection", "close") // without it net/http reads the rest of the body before it answers
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(answer))) // complete before the handler ends
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = io.WriteString(w, answer)
	_ = rc.Flush()
	_, _ = io.CopyN(io.Discard, r.Body, maxRequestBytes)
}

// origin starts a log line: the route and, with tokens configured, the consumer.
func origin(r *http.Request, route string) []any {
	attrs := []any{"route", route}
	if consumer, ok := r.Context().Value(consumerKey{}).(string); ok {
		attrs = append(attrs, "consumer", consumer)
	}
	return attrs
}

func routeOf(p limit.Priority) string {
	if p == limit.High {
		return "sync"
	}
	return "job"
}
