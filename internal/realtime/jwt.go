package realtime

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"go.uber.org/zap"
)

type JWKS struct {
	Keys []JSONWebKey `json:"keys"`
}

type JSONWebKey struct {
	Kid string `json:"kid"`
	Kty string `json:"kty"`
	Alg string `json:"alg"`
	Use string `json:"use"`

	// RSA fields
	N string `json:"n"`
	E string `json:"e"`

	// EC fields
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

// The JWKS is read by every WebSocket handshake and replaced by the
// background refresher, so it lives behind an atomic pointer.
var (
	cachedJWKS     atomic.Pointer[JWKS]
	jwksProjectURL string // set once in StartJWKSRefresher, before any reader

	jwksHTTP = &http.Client{Timeout: 10 * time.Second}

	// on-demand refresh (unknown kid) is rate-limited
	jwksRefreshMu   sync.Mutex
	jwksLastRefresh time.Time
)

const (
	jwksRefreshEvery    = 10 * time.Minute
	jwksMinRefreshDelay = 1 * time.Minute
)

// SetJWKS replaces the cached key set.
func SetJWKS(j *JWKS) { cachedJWKS.Store(j) }

// CurrentJWKS returns the cached key set (nil if never loaded).
func CurrentJWKS() *JWKS { return cachedJWKS.Load() }

// FetchJWKS downloads the project's JWKS. On any failure the cached set
// is left untouched, so a temporary Supabase outage never wipes good keys.
func FetchJWKS(projectURL string) (*JWKS, error) {
	resp, err := jwksHTTP.Get(projectURL + "/auth/v1/.well-known/jwks.json")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("jwks: unexpected status %d", resp.StatusCode)
	}

	var jwks JWKS
	if err := json.NewDecoder(resp.Body).Decode(&jwks); err != nil {
		return nil, err
	}
	if len(jwks.Keys) == 0 {
		return nil, errors.New("jwks: no keys returned")
	}

	SetJWKS(&jwks)
	return &jwks, nil
}

// StartJWKSRefresher re-fetches the JWKS periodically so Supabase key
// rotation doesn't break WebSocket auth until the next restart.
func StartJWKSRefresher(ctx context.Context, projectURL string, logger *zap.SugaredLogger) {
	jwksProjectURL = projectURL
	go func() {
		t := time.NewTicker(jwksRefreshEvery)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if _, err := refreshJWKS(true); err != nil {
					logger.Warnw("JWKS refresh failed, keeping cached keys", "error", err)
				}
			}
		}
	}()
}

// refreshJWKS fetches a fresh JWKS. Unless force is set, it does nothing
// if a refresh ran less than jwksMinRefreshDelay ago (so tokens with a
// bogus kid can't be used to hammer Supabase).
func refreshJWKS(force bool) (bool, error) {
	if jwksProjectURL == "" {
		return false, nil
	}
	jwksRefreshMu.Lock()
	defer jwksRefreshMu.Unlock()
	if !force && time.Since(jwksLastRefresh) < jwksMinRefreshDelay {
		return false, nil
	}
	jwksLastRefresh = time.Now()
	if _, err := FetchJWKS(jwksProjectURL); err != nil {
		return false, err
	}
	return true, nil
}

func findKey(kid string) (*JSONWebKey, bool) {
	j := CurrentJWKS()
	if j == nil {
		return nil, false
	}
	for i := range j.Keys {
		if j.Keys[i].Kid == kid {
			return &j.Keys[i], true
		}
	}
	return nil, false
}

func (j *JSONWebKey) RSAPublicKey() (*rsa.PublicKey, error) {
	nBytes, err := base64.RawURLEncoding.DecodeString(j.N)
	if err != nil {
		return nil, err
	}
	eBytes, err := base64.RawURLEncoding.DecodeString(j.E)
	if err != nil {
		return nil, err
	}

	e := 0
	for _, b := range eBytes {
		e = e<<8 + int(b)
	}

	pub := &rsa.PublicKey{
		N: new(big.Int).SetBytes(nBytes),
		E: e,
	}
	return pub, nil
}

func (j *JSONWebKey) ECDSAPublicKey() (*ecdsa.PublicKey, error) {
	if j.Kty != "EC" || j.Crv != "P-256" {
		return nil, fmt.Errorf("unsupported EC key type or curve")
	}

	xBytes, err := base64.RawURLEncoding.DecodeString(j.X)
	if err != nil {
		return nil, err
	}
	yBytes, err := base64.RawURLEncoding.DecodeString(j.Y)
	if err != nil {
		return nil, err
	}

	pub := &ecdsa.PublicKey{
		Curve: elliptic.P256(),
		X:     new(big.Int).SetBytes(xBytes),
		Y:     new(big.Int).SetBytes(yBytes),
	}
	return pub, nil
}

func claimString(claims jwt.MapClaims, key string) string {
	if val, ok := claims[key].(string); ok {
		return val
	}
	return "" // or return a default/fallback value
}
