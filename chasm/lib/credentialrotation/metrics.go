package credentialrotation

import (
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/common/metrics"
)

var (
	publishedCounter = metrics.NewCounterDef(
		"credential_rotation_published",
		metrics.WithDescription("The number of API keys written to a secret."),
	)
	failureCounter = metrics.NewCounterDef(
		"credential_rotation_failures",
		metrics.WithDescription("The number of failed attempts to issue or publish an API key, by failure type."),
	)
	pendingKeyReplacedCounter = metrics.NewCounterDef(
		"credential_rotation_pending_key_replaced",
		metrics.WithDescription("The number of API keys replaced before they were known to be published."),
	)
)

func failureTypeTag(failureType credentialrotationspb.CredentialRotationFailureType) metrics.Tag {
	return metrics.StringTag("failure_type", failureType.String())
}
