package ledger

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
)

type wireLeg struct {
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
}

func encodeLegs(legs []Leg) ([]byte, error) {
	out := make([]wireLeg, len(legs))
	for i, l := range legs {
		out[i] = wireLeg{AccountID: UUIDString(l.AccountID), Amount: l.Amount}
	}
	return json.Marshal(out)
}

func encodeMetadata(m map[string]any) ([]byte, error) {
	if m == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(m)
}

func UUIDString(b [16]byte) string {
	const hex = "0123456789abcdef"
	out := make([]byte, 36)
	j := 0
	for i := 0; i < 16; i++ {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out[j] = '-'
			j++
		}
		out[j] = hex[b[i]>>4]
		out[j+1] = hex[b[i]&0x0f]
		j += 2
	}
	return string(out)
}

func ParseUUID(s string) ([16]byte, error) {
	var out [16]byte
	if len(s) != 36 {
		return out, fmt.Errorf("invalid uuid length %d", len(s))
	}
	j := 0
	for i := 0; i < 36; i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return out, fmt.Errorf("invalid uuid: missing - at %d", i)
			}
			continue
		}
		v, ok := hexNibble(c)
		if !ok {
			return out, fmt.Errorf("invalid uuid char at %d", i)
		}
		if j%2 == 0 {
			out[j/2] = v << 4
		} else {
			out[j/2] |= v
		}
		j++
	}
	return out, nil
}

func hexNibble(c byte) (byte, bool) {
	switch {
	case '0' <= c && c <= '9':
		return c - '0', true
	case 'a' <= c && c <= 'f':
		return 10 + c - 'a', true
	case 'A' <= c && c <= 'F':
		return 10 + c - 'A', true
	default:
		return 0, false
	}
}

func NewUUID() [16]byte {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Errorf("rand: %w", err))
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return b
}
