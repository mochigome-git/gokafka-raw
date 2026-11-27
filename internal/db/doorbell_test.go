package db

import "testing"

func TestUUIDRe(t *testing.T) {
	ok := []string{"8018052b-45f8-46c3-b2fd-3ac2c15cd6f4", "8018052B-45F8-46C3-B2FD-3AC2C15CD6F4"}
	bad := []string{"", "abc", "8018052b-45f8-46c3-b2fd-3ac2c15cd6f4; DROP TABLE x", "x'; --", "8018052b45f846c3b2fd3ac2c15cd6f4"}
	for _, s := range ok {
		if !uuidRe.MatchString(s) {
			t.Errorf("expected UUID match: %q", s)
		}
	}
	for _, s := range bad {
		if uuidRe.MatchString(s) {
			t.Errorf("expected reject: %q", s)
		}
	}
}
