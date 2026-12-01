package httputils

import (
	"encoding/json"
	"net/http"
)

func Reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func Fail(w http.ResponseWriter, code int, err error) {
	Reply(w, code, map[string]string{"msg": err.Error()})
}
