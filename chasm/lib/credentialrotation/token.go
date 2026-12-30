package credentialrotation

import (
	"encoding/json"
	"fmt"
	"io"
)

const redacted = "[REDACTED]"

// RedactedToken holds an API key and keeps it out of formatted and JSON output.
type RedactedToken struct {
	// A pointer, so that formatting a struct that holds the token in an unexported field prints an address.
	value *string
}

func NewRedactedToken(value string) RedactedToken {
	return RedactedToken{value: &value}
}

// Reveal returns the API key.
func (t RedactedToken) Reveal() string {
	if t.value == nil {
		return ""
	}
	return *t.value
}

func (t RedactedToken) String() string {
	return redacted
}

func (t RedactedToken) Format(state fmt.State, _ rune) {
	_, _ = io.WriteString(state, redacted)
}

func (t RedactedToken) MarshalJSON() ([]byte, error) {
	return json.Marshal(redacted)
}
