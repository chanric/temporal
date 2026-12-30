package credentialrotation

import (
	"go.temporal.io/server/chasm"
	credentialrotationpb "go.temporal.io/server/chasm/lib/credentialrotation/gen/credentialrotationpb/v1"
	"google.golang.org/grpc"
)

type Library struct {
	chasm.UnimplementedLibrary

	config            *Config
	handler           *handler
	rotateTaskHandler *rotateTaskHandler
}

// NewNilLibrary registers persisted component and task types for offline readers.
func NewNilLibrary() *Library {
	return &Library{}
}

func newLibrary(config *Config, handler *handler, rotateTaskHandler *rotateTaskHandler) *Library {
	return &Library{config: config, handler: handler, rotateTaskHandler: rotateTaskHandler}
}

func (l *Library) Name() string {
	return libraryName
}

func (l *Library) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*Rotation](
			componentName,
			chasm.WithBusinessIDAlias("SecretArn"),
			chasm.WithContextValues(map[any]any{configContextKey{}: l.config}),
		),
	}
}

func (l *Library) Tasks() []*chasm.RegistrableTask {
	return []*chasm.RegistrableTask{
		chasm.NewRegistrableSideEffectTask("rotate", l.rotateTaskHandler),
		chasm.NewRegistrablePureTask("retry", &retryTaskHandler{}),
		chasm.NewRegistrablePureTask(
			"rotationDue",
			&rotationDueTaskHandler{},
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace),
		),
		chasm.NewRegistrablePureTask("replacePendingKey", &replacePendingKeyTaskHandler{}),
	}
}

func (l *Library) RegisterServices(server *grpc.Server) {
	credentialrotationpb.RegisterCredentialRotationServiceServer(server, l.handler)
}
