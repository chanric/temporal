package credentialrotation

import (
	"go.temporal.io/server/chasm"
	credentialrotationpb "go.temporal.io/server/chasm/lib/credentialrotation/gen/credentialrotationpb/v1"
	"go.uber.org/fx"
)

func register(registry *chasm.Registry, library *Library) error {
	return registry.Register(library)
}

var Module = fx.Module(
	"chasm.lib.credentialrotation",
	fx.Provide(configProvider),
	fx.Provide(newHandler),
	fx.Provide(fx.Annotate(newLocalKeyIssuer, fx.As(new(KeyIssuer)))),
	fx.Provide(func() SecretPublisher { return newAWSPublisher(loadDefaultAWSConfig) }),
	fx.Provide(newRotateTaskHandler),
	fx.Provide(newLibrary),
	fx.Invoke(register),
)

var FrontendModule = fx.Module(
	"chasm.lib.credentialrotation.frontend",
	fx.Provide(credentialrotationpb.NewCredentialRotationServiceLayeredClient),
	fx.Invoke(func(registry *chasm.Registry) error {
		return registry.Register(NewNilLibrary())
	}),
)
