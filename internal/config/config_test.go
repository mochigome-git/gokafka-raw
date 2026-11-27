package config

import (
	"net/url"
	"testing"
)

func TestUserInfoRoundTrip(t *testing.T) {
	for _, pw := range []string{"simplePass123", "p@ss/w?rd#1!", "a:b;c=d&e+f$", "pre%40encoded"} {
		u, err := url.Parse("postgresql://" + userInfo("postgres.ref", pw) + "@h:5432/db")
		if err != nil {
			t.Fatalf("%q: %v", pw, err)
		}
		got, _ := u.User.Password()
		want := pw
		if pw == "pre%40encoded" {
			want = "pre@encoded" // pre-encoded values pass through unchanged, decoded by the driver as before
		}
		if got != want || u.User.Username() != "postgres.ref" {
			t.Fatalf("%q: got user=%q pw=%q", pw, u.User.Username(), got)
		}
	}
}
