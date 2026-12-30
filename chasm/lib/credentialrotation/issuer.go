package credentialrotation

import (
	"context"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v4"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
)

// issuedAtSkew is how far a server's clock may be behind the clock of the host that issued a key.
const issuedAtSkew = time.Minute

type (
	// IssueKeyRequest describes the API key to issue.
	IssueKeyRequest struct {
		KeyID          string
		Namespace      string
		Subject        string
		IssueTime      time.Time
		RefreshAfter   time.Time
		ExpirationTime time.Time
	}

	// KeyIssuer creates API keys. The same request must return the same key.
	KeyIssuer interface {
		IssueKey(ctx context.Context, request IssueKeyRequest) (RedactedToken, error)
	}

	// localKeyIssuer signs keys with a private key file on this host.
	localKeyIssuer struct {
		config *Config
	}
)

var _ KeyIssuer = (*localKeyIssuer)(nil)

func newLocalKeyIssuer(config *Config) *localKeyIssuer {
	return &localKeyIssuer{config: config}
}

// IssueKey signs a JWT that grants write access to the request's namespace. It reads the signing key on each call.
func (i *localKeyIssuer) IssueKey(_ context.Context, request IssueKeyRequest) (RedactedToken, error) {
	keyFile, keyID := i.config.SigningKeyFile(), i.config.SigningKeyID()
	if keyFile == "" || keyID == "" {
		return RedactedToken{}, newSigningKeyError("signing key is not configured")
	}
	pem, err := os.ReadFile(keyFile)
	if err != nil {
		return RedactedToken{}, newSigningKeyError("signing key file cannot be read")
	}
	key, err := jwt.ParseRSAPrivateKeyFromPEM(pem)
	if err != nil {
		return RedactedToken{}, newSigningKeyError("signing key file does not hold an RSA private key")
	}

	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"jti":           request.KeyID,
		"sub":           request.Subject,
		"iat":           request.IssueTime.Add(-issuedAtSkew).Unix(),
		"refresh_after": request.RefreshAfter.Unix(),
		"exp":           request.ExpirationTime.Unix(),
		"permissions":   []string{request.Namespace + ":write"},
	})
	token.Header["kid"] = keyID
	signed, err := token.SignedString(key)
	if err != nil {
		return RedactedToken{}, newSigningKeyError("API key cannot be signed")
	}
	return NewRedactedToken(signed), nil
}

func newSigningKeyError(message string) *rotationError {
	return &rotationError{
		failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_SIGNING_KEY,
		message:     message,
	}
}
