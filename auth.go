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
)

type loginReq struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type tokenResp struct {
	Token string `json:"token"`
}

var (
	tokens   = map[string]time.Time{} 
	tokenMu  sync.RWMutex
	authUser string
	authPass string
)

func loadAuthEnv() {
	authUser = os.environ["AUTH_USER"]
	authPass = os.environ["AUTH_PASS"]
	if authUser == "" || authPass == "" {
		fmt.Print("AUTH_USER or AUTH_PASS not set in environment\n")
		os.Exit(1)
	}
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
	if req.Username != authUser || req.Password != authPass {
		http.Error(w, "unauthorized", 401)
		return
	}
	token := generateToken()
	tokenMu.Lock()
	tokens[token] = time.Now().Add(30 * 24 * time.Hour)
	tokenMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(tokenResp{Token: token})
}

func authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/login") {
			next.ServeHTTP(w, r)
			return
		}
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
		next.ServeHTTP(w, r)
	})
}
