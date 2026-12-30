package credentialrotation

import (
	"regexp"
	"strings"
	"time"

	"go.temporal.io/api/serviceerror"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	maxInterval = 365 * 24 * time.Hour
	// maxSecretARNLength is the size of the SQL columns that store a business ID.
	maxSecretARNLength = 255
	// lowestOverlap applies whatever the configured minimum is, because retry delays are a fraction of the overlap.
	lowestOverlap = time.Second
)

var (
	// secretARNPattern captures the secret name without the suffix that AWS adds.
	secretARNPattern = regexp.MustCompile(`^arn:aws[a-z-]*:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:([A-Za-z0-9/_+=.@-]+)-[A-Za-z0-9]{6}$`)
	roleARNPattern   = regexp.MustCompile(`^arn:aws[a-z-]*:iam::[0-9]{12}:role/[A-Za-z0-9/_+=,.@-]+$`)
)

// validateSettings checks the settings of a new rotation and returns a copy with defaults filled in.
func validateSettings(
	namespaceName string,
	settings *credentialrotationspb.CredentialRotationSettings,
	config *Config,
) (*credentialrotationspb.CredentialRotationSettings, error) {
	if err := validateNamespace(namespaceName); err != nil {
		return nil, err
	}
	if len(settings.GetSecretArn()) > maxSecretARNLength {
		return nil, serviceerror.NewInvalidArgumentf("secret ARN must be at most %d characters", maxSecretARNLength)
	}
	secretName := secretARNPattern.FindStringSubmatch(settings.GetSecretArn())
	if secretName == nil {
		return nil, serviceerror.NewInvalidArgument("secret ARN must be the full ARN of an AWS Secrets Manager secret")
	}
	validated := common.CloneProto(settings)
	if err := resolveTiming(namespaceName, validated, config); err != nil {
		return nil, err
	}
	if err := validateRole(namespaceName, settings, config); err != nil {
		return nil, err
	}
	if validated.GetSubject() == "" {
		validated.Subject = secretName[1]
	}
	return validated, nil
}

// validateNamespace rejects names that change the meaning of the "<namespace>:write" permission in issued keys.
func validateNamespace(namespaceName string) error {
	switch {
	case strings.TrimSpace(namespaceName) == "":
		return serviceerror.NewInvalidArgument("namespace is required")
	case namespaceName == primitives.SystemLocalNamespace, strings.Contains(namespaceName, ":"):
		return serviceerror.NewInvalidArgumentf("credential rotation is not supported for namespace %q", namespaceName)
	default:
		return nil
	}
}

// resolveTiming fills in missing durations once, before the settings are persisted.
func resolveTiming(namespaceName string, settings *credentialrotationspb.CredentialRotationSettings, config *Config) error {
	rotateEvery, lifetime := settings.GetRotateEvery(), settings.GetKeyLifetime()
	if err := validateOptionalDuration("rotate_every", rotateEvery); err != nil {
		return err
	}
	if err := validateOptionalDuration("key_lifetime", lifetime); err != nil {
		return err
	}
	interval, keyLifetime := rotateEvery.AsDuration(), lifetime.AsDuration()
	var percent int
	if rotateEvery == nil || lifetime == nil {
		percent = config.DefaultRotateAtPercent(namespaceName)
		if percent <= 50 || percent >= 100 {
			return serviceerror.NewFailedPrecondition("credentialRotation.defaultRotateAtPercent must be between 51 and 99")
		}
	}
	if rotateEvery == nil {
		if lifetime == nil {
			keyLifetime = config.DefaultKeyLifetime(namespaceName)
			if keyLifetime <= 0 || keyLifetime >= 2*maxInterval {
				return serviceerror.NewFailedPrecondition("credentialRotation.defaultKeyLifetime is outside the supported range")
			}
		}
		// Bound the lifetime before multiplying by the percentage.
		if keyLifetime >= 2*maxInterval {
			return serviceerror.NewInvalidArgumentf("key_lifetime must be less than %v", 2*maxInterval)
		}
		interval = keyLifetime * time.Duration(percent) / 100
	}
	minInterval := config.MinInterval(namespaceName)
	if interval < minInterval {
		return serviceerror.NewInvalidArgumentf("rotate_every must be at least %v", minInterval)
	}
	if interval > maxInterval {
		return serviceerror.NewInvalidArgumentf("rotate_every must be at most %v", maxInterval)
	}
	if rotateEvery != nil && lifetime == nil {
		// Invert the rotation percentage. At 80%, the remaining 20% is a quarter of the interval.
		extra := interval * time.Duration(100-percent) / time.Duration(percent)
		keyLifetime = interval + min(extra, config.MaxDefaultOverlap(namespaceName))
	}
	overlap := keyLifetime - interval
	if minOverlap := max(config.MinOverlap(namespaceName), lowestOverlap); overlap < minOverlap {
		return serviceerror.NewInvalidArgumentf("key_lifetime must exceed rotate_every by at least %v", minOverlap)
	}
	if overlap >= interval {
		return serviceerror.NewInvalidArgument("key_lifetime must be less than twice rotate_every")
	}
	settings.RotateEvery = durationpb.New(interval)
	settings.KeyLifetime = durationpb.New(keyLifetime)
	return nil
}

// validateOptionalDuration returns an error if the duration is set but not positive.
func validateOptionalDuration(fieldName string, duration *durationpb.Duration) error {
	if duration != nil && (!duration.IsValid() || duration.AsDuration() <= 0) {
		return serviceerror.NewInvalidArgumentf("%s must be a positive duration", fieldName)
	}
	return nil
}

func validateRole(namespaceName string, settings *credentialrotationspb.CredentialRotationSettings, config *Config) error {
	roleARN, externalID := settings.GetRoleArn(), settings.GetExternalId()
	switch {
	case config.RequireRoleAndExternalID(namespaceName) && (roleARN == "" || externalID == ""):
		return serviceerror.NewInvalidArgument("role ARN and external ID are required")
	case roleARN == "" && externalID != "":
		return serviceerror.NewInvalidArgument("external ID requires a role ARN")
	case roleARN != "" && !roleARNPattern.MatchString(roleARN):
		return serviceerror.NewInvalidArgument("role ARN is not valid")
	default:
		return nil
	}
}
