package httputils

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReply(t *testing.T) {
	w := httptest.NewRecorder()
	Reply(w, http.StatusCreated, map[string]int{"term": 2})
	if w.Code != http.StatusCreated || w.Header().Get("Content-Type") != "application/json" || w.Body.String() != "{\"term\":2}\n" {
		t.Fatalf("code=%d type=%q body=%q", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
}

func TestFail(t *testing.T) {
	w := httptest.NewRecorder()
	Fail(w, http.StatusNotFound, errors.New("no such timeline"))
	if w.Code != http.StatusNotFound || w.Header().Get("Content-Type") != "application/json" || w.Body.String() != "{\"msg\":\"no such timeline\"}\n" {
		t.Fatalf("code=%d type=%q body=%q", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
}
