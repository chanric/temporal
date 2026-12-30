package credentialrotation

import (
	"time"

	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
)

var Enabled = dynamicconfig.NewNamespaceBoolSetting(
	"credentialRotation.enabled",
	false,
	`Allows new credential rotations to be created. Existing rotations keep running when this is turned off.`,
)

var SigningKeyFile = dynamicconfig.NewGlobalStringSetting(
	"credentialRotation.signingKeyFile",
	"",
	`Path on the history host of the PEM file holding the RSA private key that signs issued API keys. The keys have no
audience and carry "<namespace>:write" in the "permissions" claim. A key that the history host's authorization settings
would refuse is not published.`,
)

var SigningKeyID = dynamicconfig.NewGlobalStringSetting(
	"credentialRotation.signingKeyID",
	"",
	`Key ID (kid) of the signing key in the server's JWKS.`,
)

var DefaultKeyLifetime = dynamicconfig.NewNamespaceDurationSetting(
	"credentialRotation.defaultKeyLifetime",
	30*24*time.Hour,
	`Key lifetime for new rotations that omit both timing settings.`,
)

var DefaultRotateAtPercent = dynamicconfig.NewNamespaceIntSetting(
	"credentialRotation.defaultRotateAtPercent",
	80,
	`Percentage of a key's lifetime elapsed when the next rotation is due. Used to derive either missing duration. Must be between 51 and 99.`,
)

var MaxDefaultOverlap = dynamicconfig.NewNamespaceDurationSetting(
	"credentialRotation.maxDefaultOverlap",
	7*24*time.Hour,
	`Maximum time added to the rotation interval when only rotate_every is supplied.`,
)

var MinInterval = dynamicconfig.NewNamespaceDurationSetting(
	"credentialRotation.minInterval",
	time.Hour,
	`Minimum time between rotations accepted when a rotation is created.`,
)

var MinOverlap = dynamicconfig.NewNamespaceDurationSetting(
	"credentialRotation.minOverlap",
	15*time.Minute,
	`Minimum time between scheduled rotation and key expiration.`,
)

var RetryMaxInterval = dynamicconfig.NewGlobalDurationSetting(
	"credentialRotation.retryMaxInterval",
	5*time.Minute,
	`Maximum delay between attempts to publish a key. The delay is also limited to one tenth of the overlap.`,
)

var RequireRoleAndExternalID = dynamicconfig.NewNamespaceBoolSetting(
	"credentialRotation.requireRoleAndExternalID",
	true,
	`Requires a role ARN and external ID when a rotation is created. When off, rotations may write secrets with the
server's own AWS identity.`,
)

type Config struct {
	Enabled                  dynamicconfig.BoolPropertyFnWithNamespaceFilter
	SigningKeyFile           dynamicconfig.StringPropertyFn
	SigningKeyID             dynamicconfig.StringPropertyFn
	DefaultKeyLifetime       dynamicconfig.DurationPropertyFnWithNamespaceFilter
	DefaultRotateAtPercent   dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxDefaultOverlap        dynamicconfig.DurationPropertyFnWithNamespaceFilter
	MinInterval              dynamicconfig.DurationPropertyFnWithNamespaceFilter
	MinOverlap               dynamicconfig.DurationPropertyFnWithNamespaceFilter
	RetryMaxInterval         dynamicconfig.DurationPropertyFn
	RequireRoleAndExternalID dynamicconfig.BoolPropertyFnWithNamespaceFilter
}

type configContextKey struct{}

func configFromContext(ctx chasm.Context) *Config {
	//nolint:revive // unchecked-type-assertion: missing config indicates a library registration bug
	return ctx.Value(configContextKey{}).(*Config)
}

func configProvider(dc *dynamicconfig.Collection) *Config {
	return &Config{
		Enabled:                  Enabled.Get(dc),
		SigningKeyFile:           SigningKeyFile.Get(dc),
		SigningKeyID:             SigningKeyID.Get(dc),
		DefaultKeyLifetime:       DefaultKeyLifetime.Get(dc),
		DefaultRotateAtPercent:   DefaultRotateAtPercent.Get(dc),
		MaxDefaultOverlap:        MaxDefaultOverlap.Get(dc),
		MinInterval:              MinInterval.Get(dc),
		MinOverlap:               MinOverlap.Get(dc),
		RetryMaxInterval:         RetryMaxInterval.Get(dc),
		RequireRoleAndExternalID: RequireRoleAndExternalID.Get(dc),
	}
}
