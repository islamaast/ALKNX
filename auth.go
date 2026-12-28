package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/joho/godotenv"
)

type loginReq struct {
	User string `json:"user"`
	Pass string `json:"pass"`
}

var tokens = map[string]time.Time{} 

var tokenMu sync.RWMu tex

var username string
var password string

func initAuth() {
	_ = godotenv.Load(".env")
	username = os.GetEnv("SCANNER_USER")
	password = os.GetEnv("SCANNER_PASS")
}

func generateToken() string {
	b := make([]byte, 32)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}
	var req loginReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", 400)
		return
	}
	if req.User != username || req.Pass != password {
		http.Error(w, "unauthorized", 401)
		return
	}
	token := generateToken()
	tokenMu.Lock()
	tokens[token] = time.Now().Add(30 * 24 * time.Hour)
	tokenMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"token": token})
}

func authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "Bearer ") {
			http.Error(w, "unauthorized", 401)
			return
		}
		token := strings.TrimPrefix(auth, "Bearer ")
		tokenMu.RLock()
		exp, ok := tokens[token]
		tokenMu.RUnlock()
		if !ok || time.Now().After(exp) {
			http.Error(w, "unauthorized", 401)
			return
		}
		next(w, r)
	}
}
