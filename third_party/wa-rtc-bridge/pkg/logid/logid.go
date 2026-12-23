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

// MaskError is err for a log line or a notice: its text through Mask, and errors.Is and As
// see through it; nil stays nil. For every Matrix request made as a ghost: the error of one
// without an answer holds its URL, and that the user ID, maybe with a number.
func MaskError(err error) error { return MaskErrorBy(err, Mask) }

// MaskErrorBy is MaskError with a mask of its own (wa.MaskText).
func MaskErrorBy(err error, mask func(string) string) error {
	if err == nil {
		return nil
	}
	return &maskedError{err, mask}
}

type maskedError struct {
	err  error
	mask func(string) string
}

func (e *maskedError) Error() string { return e.mask(e.err.Error()) }
func (e *maskedError) Unwrap() error { return e.err }

// shortLen is how much of a UUID ShortID keeps: 8 hex digits, 32 bits, unique enough
// among the handful of accounts and devices a call log names.
const shortLen = 8

// ShortID is what a log line shows of a Signal account ID (an ACI or PNI UUID, with or
// without signalmeow's "PNI:" prefix): its first 8 hex digits, lower case, with the
// prefix kept. Anything that is not a UUID is returned unchanged.
func ShortID(id string) string {
	prefix, u := "", id
	if i := strings.IndexByte(id, ':'); i >= 0 {
		prefix, u = id[:i+1], id[i+1:]
	}
	if !isUUID(u) {
		return id
	}
	return prefix + strings.ToLower(u[:shortLen])
}

// MaskIDs is Mask for a log line written by code we do not control (signalmeow logs
// the account's own ACI): every UUID in s is shortened as ShortID does, then the digit
// runs of a phone number are masked. A short ID made only of digits is masked too
// ("pn-…"), which loses nothing but its readability.
func MaskIDs(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		if i+uuidLen <= len(s) && isUUID(s[i:i+uuidLen]) && (i == 0 || !isHex(s[i-1])) &&
			(i+uuidLen == len(s) || !isHex(s[i+uuidLen])) {
			b.WriteString(strings.ToLower(s[i : i+shortLen]))
			i += uuidLen
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return Mask(b.String())
}

// uuidLen is a UUID's text form: 8-4-4-4-12 hex digits.
const uuidLen = 36

func isUUID(s string) bool {
	if len(s) != uuidLen {
		return false
	}
	for i := range len(s) {
		switch i {
		case 8, 13, 18, 23:
			if s[i] != '-' {
				return false
			}
		default:
			if !isHex(s[i]) {
				return false
			}
		}
	}
	return true
}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}
