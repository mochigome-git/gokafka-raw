package realtime

import (
	"context"
	"fmt"
	"gokafka-raw/internal/db"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
)

// wsMaxMessageBytes caps a single inbound WebSocket message (1 MiB is far
// above any realistic subscribe request).
const wsMaxMessageBytes = 1 << 20

// allowedOrigins is the browser Origin allow-list (WS_ALLOWED_ORIGINS).
// Empty = allow every origin, which is the previous behavior.
var allowedOrigins atomic.Pointer[[]string]

// SetAllowedOrigins sets the Origin allow-list. Entries are compared
// case-insensitively; "*" allows everything.
func SetAllowedOrigins(origins []string) {
	clean := make([]string, 0, len(origins))
	for _, o := range origins {
		if o = strings.TrimRight(strings.TrimSpace(o), "/"); o != "" {
			clean = append(clean, strings.ToLower(o))
		}
	}
	allowedOrigins.Store(&clean)
}

func checkOrigin(r *http.Request) bool {
	list := allowedOrigins.Load()
	if list == nil || len(*list) == 0 {
		return true // not configured: unchanged behavior
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		// Non-browser clients (devices, wscat, backend services) don't
		// send Origin; cross-site hijacking is a browser-only attack.
		return true
	}
	origin = strings.ToLower(strings.TrimRight(origin, "/"))
	for _, o := range *list {
		if o == "*" || o == origin {
			return true
		}
	}
	return false
}

var upgrader = websocket.Upgrader{CheckOrigin: checkOrigin}

func VerifySupabaseToken(tokenString string) (jwt.MapClaims, error) {
	if CurrentJWKS() == nil {
		// startup fetch may have failed; try once (rate-limited)
		_, _ = refreshJWKS(false)
		if CurrentJWKS() == nil {
			return nil, fmt.Errorf("JWKS not loaded")
		}
	}

	token, err := jwt.Parse(tokenString, func(token *jwt.Token) (any, error) {
		kid, ok := token.Header["kid"].(string)
		if !ok {
			return nil, fmt.Errorf("missing kid")
		}

		key, found := findKey(kid)
		if !found {
			// Possibly a freshly rotated key: refresh (rate-limited) and retry.
			if refreshed, _ := refreshJWKS(false); refreshed {
				key, found = findKey(kid)
			}
		}
		if !found {
			return nil, fmt.Errorf("key not found")
		}

		switch token.Header["alg"] {
		case "RS256":
			return key.RSAPublicKey()
		case "ES256":
			return key.ECDSAPublicKey()
		default:
			return nil, fmt.Errorf("unsupported alg: %s", token.Header["alg"])
		}
	}, jwt.WithValidMethods([]string{"RS256", "ES256"}))

	if err != nil || !token.Valid {
		return nil, fmt.Errorf("invalid token: %w", err)
	}

	claims := token.Claims.(jwt.MapClaims)

	// Optional: enforce issuer & audience
	if claims["aud"] != "authenticated" {
		return nil, fmt.Errorf("invalid audience: %v", claims["aud"])
	}

	return claims, nil
}

func ServeWS(hub *Hub, dbMgr *db.DBManager, w http.ResponseWriter, r *http.Request) {
	// test connection usage
	// wscat -c "ws://localhost/ws?token={jwt_token}"
	// {"action":"subscribe","device_ids":["8018052b-45f8-46c3-b2fd-3ac2c15cd6f4"]}

	token := r.URL.Query().Get("token")

	if token == "" {
		authHeader := r.Header.Get("Authorization")
		if authHeader != "" {
			token = strings.TrimPrefix(authHeader, "Bearer ")
		}
	}
	if token == "" {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	claims, err := VerifySupabaseToken(token)
	if err != nil {
		http.Error(w, "Invalid token", http.StatusUnauthorized)
		return
	}

	userID := claimString(claims, "sub")

	lookupCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	tenantID, err := db.SelectTenantIDByUserID(lookupCtx, dbMgr.Pool(), userID)
	cancel()
	if err != nil {
		http.Error(w, "Tenant not found", http.StatusUnauthorized)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Println("Upgrade error:", err)
		return
	}

	// Subscribe messages are tiny; cap inbound frames so one client can't
	// make the server buffer an arbitrarily large message in memory.
	conn.SetReadLimit(wsMaxMessageBytes)

	client := NewClient(conn, hub, userID, tenantID)
	client.DBMgr = dbMgr

	hub.mu.Lock()
	hub.clientSubs[client] = make(map[SubscriptionKey]bool)
	hub.mu.Unlock()

	defer func() {
		fmt.Println("Client disconnected:", conn.RemoteAddr())
		hub.Unsubscribe(client)
		client.conn.Close()
		// Unsubscribe (above) removed the client from every room under the
		// hub lock, so no broadcaster can send on it anymore; closing lets
		// WritePump exit instead of leaking one goroutine per client.
		close(client.send)
	}()

	go client.WritePump()
	client.ReadPump()
}
