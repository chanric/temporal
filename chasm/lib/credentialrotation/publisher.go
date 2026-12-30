package credentialrotation

import (
	"context"
)

type (
	// PublishSecretRequest describes a write to a secret.
	PublishSecretRequest struct {
		SecretARN  string
		RoleARN    string
		ExternalID string
		// RequestToken makes repeated writes of the same token safe.
		RequestToken string
		Token        RedactedToken
	}

	// SecretPublisher replaces the value of a secret.
	SecretPublisher interface {
		// PublishSecret makes the token the current value of the secret. It calls confirm after finding the value to
		// replace, and writes nothing if confirm fails. It fails if another value has become current since then.
		PublishSecret(ctx context.Context, request PublishSecretRequest, confirm func(context.Context) error) error
	}
)
