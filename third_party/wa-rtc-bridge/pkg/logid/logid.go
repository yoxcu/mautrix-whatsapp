// Package logid turns the IDs that can carry a phone number into what the call logs may
// show (m5-plan §10): a short, stable pseudonym instead of the number.
package logid

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// minDigits is the shortest digit run Mask takes for a phone number (E.164 has 7-15).
const minDigits = 7

// lidPrefix marks a LID in mautrix-whatsapp's ghost user IDs (@whatsapp_lid-<LID>:…):
// a LID is an ID, not a number, so Mask keeps it.
const lidPrefix = "lid-"

// Hash is s's pseudonym: the first 8 hex digits of its SHA-256, the same in every run,
// so log lines about one ID still match up.
func Hash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:4])
}

// Mask replaces every run of 7 or more ASCII digits in s, i.e. a phone number in a
// Matrix user ID (a contact's ghost), a call.member state key or a LiveKit identity, with
// "pn-" and the run's Hash. A run right after "lid-" is a LID and stays.
func Mask(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		j := i
		for j < len(s) && s[j] >= '0' && s[j] <= '9' {
			j++
		}
		switch {
		case j == i:
			b.WriteByte(s[i])
			i++
			continue
		case j-i >= minDigits && !strings.HasSuffix(s[:i], lidPrefix):
			b.WriteString("pn-" + Hash(s[i:j]))
		default:
			b.WriteString(s[i:j])
		}
		i = j
	}
	return b.String()
}
