package credentialrotation

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRedactedToken(t *testing.T) {
	t.Parallel()
	const value = "known-token-value"
	token := NewRedactedToken(value)
	require.Equal(t, value, token.Reveal())

	request := PublishSecretRequest{SecretARN: testSecretARN, Token: token}
	unexported := struct{ token RedactedToken }{token: token}
	hexValue := fmt.Sprintf("%x", value)
	for _, format := range []string{"%s", "%v", "%+v", "%#v", "%q", "%x", "%X", "%d"} {
		for _, target := range []any{token, &token, request, &request, unexported, &unexported} {
			output := fmt.Sprintf(format, target)
			require.NotContains(t, output, value, format)
			require.NotContains(t, output, hexValue, format)
		}
	}
	for _, target := range []any{token, &token, request, &request} {
		output, err := json.Marshal(target)
		require.NoError(t, err)
		require.NotContains(t, string(output), value)
	}
}
