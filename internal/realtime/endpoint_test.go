package realtime

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func setupJWKS(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	enc := base64.RawURLEncoding
	CachedJWKS = &JWKS{Keys: []JSONWebKey{{
		Kid: "k1", Kty: "EC", Crv: "P-256", Alg: "ES256",
		X: enc.EncodeToString(priv.X.FillBytes(make([]byte, 32))),
		Y: enc.EncodeToString(priv.Y.FillBytes(make([]byte, 32))),
	}}}
	t.Cleanup(func() { CachedJWKS = nil })
	return priv
}

func claims() jwt.MapClaims {
	return jwt.MapClaims{"sub": "user-1", "aud": "authenticated", "exp": time.Now().Add(time.Hour).Unix()}
}

func TestVerifySupabaseToken_ValidES256(t *testing.T) {
	priv := setupJWKS(t)
	tok := jwt.NewWithClaims(jwt.SigningMethodES256, claims())
	tok.Header["kid"] = "k1"
	s, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifySupabaseToken(s); err != nil {
		t.Fatalf("valid ES256 token rejected: %v", err)
	}
}

// A token signed with HS256 and the former hard-coded secret must be
// rejected (it used to be accepted for any kid present in the JWKS).
func TestVerifySupabaseToken_RejectsForgedHS256(t *testing.T) {
	setupJWKS(t)
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims())
	tok.Header["kid"] = "k1"
	s, err := tok.SignedString([]byte("LEGACY_HS256_SECRET"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifySupabaseToken(s); err == nil {
		t.Fatal("forged HS256 token was accepted")
	}
}
