package token

import (
	"strings"
	"testing"
	"time"
)

func TestRoundTripAndRejects(t *testing.T) {
	s := NewSigner("0123456789abcdef0123456789abcdef")
	tok := Token{Kind: Session, Site: "site-a", ID: NewID(), Time: time.UnixMilli(1_700_000_000_123)}
	v := s.Encode(tok)

	got, err := s.Decode(v, Session, "site-a")
	if err != nil || got != tok {
		t.Fatalf("decode = %+v, %v; want %+v", got, err, tok)
	}

	other := NewSigner("ffffffffffffffffffffffffffffffff")
	tampered := strings.Replace(v, v[2:3], string(rune(v[2]^1)), 1)
	cases := map[string]func() error{
		"wrong site":   func() error { _, err := s.Decode(v, Session, "site-b"); return err },
		"wrong kind":   func() error { _, err := s.Decode(v, Ticket, "site-a"); return err },
		"wrong secret": func() error { _, err := other.Decode(v, Session, "site-a"); return err },
		"tampered":     func() error { _, err := s.Decode(tampered, Session, "site-a"); return err },
		"garbage":      func() error { _, err := s.Decode("nope", Session, "site-a"); return err },
		"empty":        func() error { _, err := s.Decode("", Session, "site-a"); return err },
	}
	for name, f := range cases {
		if f() == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func FuzzDecode(f *testing.F) {
	s := NewSigner("0123456789abcdef0123456789abcdef")
	f.Add(s.Encode(Token{Kind: Ticket, Site: "a", ID: "x", Time: time.Now()}))
	f.Add("a.b")
	f.Fuzz(func(t *testing.T, v string) {
		_, _ = s.Decode(v, Ticket, "a") // must never panic
	})
}
