package credentialrotation

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v4"
	"github.com/stretchr/testify/require"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
)

const testSigningKeyID = "test-key-1"

// newTestSigningKey writes an RSA private key and its JWKS, and returns their paths.
func newTestSigningKey(t *testing.T) (keyFile string, jwksFile string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	dir := t.TempDir()

	keyFile = filepath.Join(dir, "private-key.pem")
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	}), 0o600))

	jwks, err := json.Marshal(map[string]any{"keys": []map[string]any{{
		"kty": "RSA",
		"use": "sig",
		"alg": "RS256",
		"kid": testSigningKeyID,
		"n":   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}}})
	require.NoError(t, err)
	jwksFile = filepath.Join(dir, "jwks.json")
	require.NoError(t, os.WriteFile(jwksFile, jwks, 0o600))
	return keyFile, jwksFile
}

func newTestIssuer(keyFile string) *localKeyIssuer {
	issuerConfig := testConfig()
	issuerConfig.SigningKeyFile = dynamicconfig.GetStringPropertyFn(keyFile)
	issuerConfig.SigningKeyID = dynamicconfig.GetStringPropertyFn(testSigningKeyID)
	return newLocalKeyIssuer(issuerConfig)
}

func testIssueKeyRequest(issueTime time.Time) IssueKeyRequest {
	return IssueKeyRequest{
		KeyID:          "key-id",
		Namespace:      testNamespace,
		Subject:        "worker-key",
		IssueTime:      issueTime,
		RefreshAfter:   issueTime.Add(45 * time.Minute),
		ExpirationTime: issueTime.Add(time.Hour),
	}
}

func getTestClaims(t *testing.T, jwksFile string, token RedactedToken) (*authorization.Claims, error) {
	t.Helper()
	cfg := &config.Authorization{JWTKeyProvider: config.JWTKeyProvider{KeySourceURIs: []string{"file://" + jwksFile}}}
	keyProvider := authorization.NewDefaultTokenKeyProvider(cfg, log.NewTestLogger())
	mapper := authorization.NewDefaultJWTClaimMapper(keyProvider, cfg, log.NewTestLogger())
	return mapper.GetClaims(&authorization.AuthInfo{AuthToken: "Bearer " + token.Reveal()})
}

func TestLocalIssuerIsDeterministic(t *testing.T) {
	t.Parallel()
	keyFile, _ := newTestSigningKey(t)
	issuer := newTestIssuer(keyFile)
	first, err := issuer.IssueKey(t.Context(), testIssueKeyRequest(testStart))
	require.NoError(t, err)
	second, err := issuer.IssueKey(t.Context(), testIssueKeyRequest(testStart))
	require.NoError(t, err)
	require.Equal(t, first.Reveal(), second.Reveal())
}

func TestLocalIssuerClaims(t *testing.T) {
	t.Parallel()
	keyFile, _ := newTestSigningKey(t)
	token, err := newTestIssuer(keyFile).IssueKey(t.Context(), testIssueKeyRequest(testStart))
	require.NoError(t, err)

	parsed, _, err := jwt.NewParser().ParseUnverified(token.Reveal(), jwt.MapClaims{})
	require.NoError(t, err)
	require.Equal(t, map[string]any{"alg": "RS256", "typ": "JWT", "kid": testSigningKeyID}, parsed.Header)
	require.Equal(t, jwt.MapClaims{
		"jti":           "key-id",
		"sub":           "worker-key",
		"iat":           float64(testStart.Add(-time.Minute).Unix()),
		"refresh_after": float64(testStart.Add(45 * time.Minute).Unix()),
		"exp":           float64(testStart.Add(time.Hour).Unix()),
		"permissions":   []any{testNamespace + ":write"},
	}, parsed.Claims)
}

func TestLocalIssuerAcceptedByClaimMapper(t *testing.T) {
	t.Parallel()
	keyFile, jwksFile := newTestSigningKey(t)
	token, err := newTestIssuer(keyFile).IssueKey(t.Context(), testIssueKeyRequest(time.Now()))
	require.NoError(t, err)
	claims, err := getTestClaims(t, jwksFile, token)
	require.NoError(t, err)
	require.Equal(t, &authorization.Claims{
		AuthType:   "jwt",
		Subject:    "worker-key",
		Namespaces: map[string]authorization.Role{testNamespace: authorization.RoleWriter},
	}, claims)
}

func TestLocalIssuerToleratesClockSkew(t *testing.T) {
	t.Parallel()
	keyFile, jwksFile := newTestSigningKey(t)
	token, err := newTestIssuer(keyFile).IssueKey(t.Context(), testIssueKeyRequest(time.Now().Add(50*time.Second)))
	require.NoError(t, err)
	_, err = getTestClaims(t, jwksFile, token)
	require.NoError(t, err)
}

func TestLocalIssuerErrors(t *testing.T) {
	t.Parallel()
	badFile := filepath.Join(t.TempDir(), "bad-key.pem")
	require.NoError(t, os.WriteFile(badFile, []byte("secret-file-content"), 0o600))
	goodFile, _ := newTestSigningKey(t)
	withoutKeyID := newTestIssuer(goodFile)
	withoutKeyID.config.SigningKeyID = dynamicconfig.GetStringPropertyFn("")

	for _, tc := range []struct {
		name   string
		issuer *localKeyIssuer
	}{
		{name: "file not configured", issuer: newTestIssuer("")},
		{name: "key ID not configured", issuer: withoutKeyID},
		{name: "missing file", issuer: newTestIssuer(filepath.Join(t.TempDir(), "missing-key.pem"))},
		{name: "bad PEM", issuer: newTestIssuer(badFile)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := tc.issuer.IssueKey(t.Context(), testIssueKeyRequest(testStart))
			var rotationErr *rotationError
			require.ErrorAs(t, err, &rotationErr)
			require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_SIGNING_KEY, rotationErr.failureType)
			require.NotContains(t, err.Error(), ".pem")
			require.NotContains(t, err.Error(), "secret-file-content")
		})
	}
}
