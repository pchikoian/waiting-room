// Package token signs and verifies the waiting room's cookies.
package token

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Kind tells session and ticket tokens apart, so one can't be used as the other.
type Kind byte

const (
	Session Kind = 'S' // Time = session max expiry
	Ticket  Kind = 'T' // Time = when the user joined the queue
)

// Token is the signed content of a cookie.
type Token struct {
	Kind Kind
	Site string
	ID   string
	Time time.Time
}

// ErrInvalid is returned for any malformed, tampered or mismatched token.
var ErrInvalid = errors.New("invalid token")

var b64 = base64.RawURLEncoding

// Signer creates and checks HMAC-SHA256 signed tokens.
type Signer struct{ key []byte }

// NewSigner returns a Signer using secret as the HMAC key.
func NewSigner(secret string) *Signer { return &Signer{key: []byte(secret)} }

// Encode returns the signed cookie value for t.
func (s *Signer) Encode(t Token) string {
	p := b64.EncodeToString(fmt.Appendf(nil, "%c|%s|%s|%d", t.Kind, t.Site, t.ID, t.Time.UnixMilli()))
	return p + "." + b64.EncodeToString(s.mac(p))
}

// Decode verifies v and checks that it is of the wanted kind and site.
func (s *Signer) Decode(v string, kind Kind, site string) (Token, error) {
	p, sig, ok := strings.Cut(v, ".")
	if !ok {
		return Token{}, ErrInvalid
	}
	got, err := b64.DecodeString(sig)
	if err != nil || !hmac.Equal(got, s.mac(p)) {
		return Token{}, ErrInvalid
	}
	raw, err := b64.DecodeString(p)
	if err != nil {
		return Token{}, ErrInvalid
	}
	f := strings.Split(string(raw), "|")
	if len(f) != 4 || len(f[0]) != 1 || Kind(f[0][0]) != kind || f[1] != site || f[2] == "" {
		return Token{}, ErrInvalid
	}
	ms, err := strconv.ParseInt(f[3], 10, 64)
	if err != nil {
		return Token{}, ErrInvalid
	}
	return Token{Kind: kind, Site: site, ID: f[2], Time: time.UnixMilli(ms)}, nil
}

func (s *Signer) mac(p string) []byte {
	h := hmac.New(sha256.New, s.key)
	h.Write([]byte(p))
	return h.Sum(nil)
}

// NewID returns a random 128-bit URL-safe identifier.
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails on supported platforms
	return b64.EncodeToString(b[:])
}
