package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/selivanov-tech/go-stt/internal/limit"
)

// unauthorizedDrainTimeout bounds how long a client refused before its body may go on sending.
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

func refuseUnauthorized(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	refuseEarly(w, r, http.StatusUnauthorized, map[string]any{"error": "a valid bearer token is required"})
}

// refuseEarly answers before it reads the body. Then it throws the body away for a
// short time: a client still sending audio could otherwise see a broken connection
// instead of the answer. A client that asked first (Expect: 100-continue) sends nothing
// after such an answer, and waiting for its body would only hold the connection.
func refuseEarly(w http.ResponseWriter, r *http.Request, code int, body map[string]any) {
	answer, _ := json.Marshal(body) // strings and numbers always marshal
	answer = append(answer, '\n')

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(unauthorizedDrainTimeout))
	_ = rc.SetWriteDeadline(time.Now().Add(unauthorizedDrainTimeout))

	h := w.Header()
	h.Set("Connection", "close") // without it net/http reads the rest of the body before it answers
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(answer))) // complete before the handler ends
	w.WriteHeader(code)
	_, _ = w.Write(answer)
	_ = rc.Flush()
	if !expectsContinue(r) {
		_, _ = io.CopyN(io.Discard, r.Body, max(maxRequestBytes, r.ContentLength))
	}
}

func expectsContinue(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get("Expect"), "100-continue")
}

// consumerOf is the name behind the token of a request, empty without authentication.
func consumerOf(r *http.Request) string {
	consumer, _ := r.Context().Value(consumerKey{}).(string)
	return consumer
}

// origin starts a log line: the route and, with tokens configured, the consumer.
func origin(route, consumer string) []any {
	attrs := []any{"route", route}
	if consumer != "" {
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
