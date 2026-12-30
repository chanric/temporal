package credentialrotation

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
)

func TestKeyVerifier(t *testing.T) {
	t.Parallel()
	keyFile, jwksFile := newTestSigningKey(t)
	_, otherJWKSFile := newTestSigningKey(t)
	token, err := newTestIssuer(keyFile).IssueKey(t.Context(), testIssueKeyRequest(time.Now()))
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		change    func(cfg *config.Authorization)
		namespace string
		refused   bool
	}{
		{name: "accepted"},
		{name: "other namespace", namespace: "other", refused: true},
		{name: "audience", change: func(cfg *config.Authorization) { cfg.Audience = "temporal" }, refused: true},
		{name: "permissions claim name", change: func(cfg *config.Authorization) { cfg.PermissionsClaimName = "scopes" }, refused: true},
		{name: "permissions pattern", change: func(cfg *config.Authorization) {
			cfg.PermissionsRegex = `^(?P<role>\w+):(?P<namespace>[\w-]+)$`
		}, refused: true},
		{name: "signing key not in JWKS", change: func(cfg *config.Authorization) {
			cfg.JWTKeyProvider.KeySourceURIs = []string{"file://" + otherJWKSFile}
		}, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := &config.Authorization{JWTKeyProvider: config.JWTKeyProvider{KeySourceURIs: []string{"file://" + jwksFile}}}
			if tc.change != nil {
				tc.change(cfg)
			}
			keyProvider := authorization.NewDefaultTokenKeyProvider(cfg, log.NewNoopLogger())
			t.Cleanup(keyProvider.Close)
			verifier := &keyVerifier{
				claimMapper:    authorization.NewDefaultJWTClaimMapper(keyProvider, cfg, log.NewNoopLogger()),
				authorizer:     authorization.NewDefaultAuthorizer(),
				audienceMapper: authorization.NewAudienceMapper(cfg.Audience),
			}
			namespaceName := testNamespace
			if tc.namespace != "" {
				namespaceName = tc.namespace
			}
			err := verifier.verifyKey(t.Context(), namespaceName, token)
			if !tc.refused {
				require.NoError(t, err)
				return
			}
			var rotationErr *rotationError
			require.ErrorAs(t, err, &rotationErr)
			require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_KEY_REFUSED, rotationErr.failureType)
			require.NotContains(t, err.Error(), token.Reveal())
		})
	}
}

func TestKeyVerifierWithoutAuthorization(t *testing.T) {
	t.Parallel()
	require.NoError(t, (&keyVerifier{}).verifyKey(t.Context(), testNamespace, NewRedactedToken("token")))
}
