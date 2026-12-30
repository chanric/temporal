package credentialrotation

import (
	"context"
	"errors"

	"go.temporal.io/api/serviceerror"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/chasm"
	credentialrotationpb "go.temporal.io/server/chasm/lib/credentialrotation/gen/credentialrotationpb/v1"
)

type handler struct {
	credentialrotationpb.UnimplementedCredentialRotationServiceServer

	config *Config
}

func newHandler(config *Config) *handler {
	return &handler{config: config}
}

// CreateRotation creates a rotation and starts issuing its first key. It returns AlreadyExists while the secret has
// an open rotation in the namespace.
func (h *handler) CreateRotation(
	ctx context.Context,
	request *credentialrotationpb.CreateRotationRequest,
) (*credentialrotationpb.CreateRotationResponse, error) {
	if !h.config.Enabled(request.GetNamespace()) {
		return nil, serviceerror.NewFailedPrecondition("credential rotation is not enabled for this namespace")
	}
	settings, err := validateSettings(request.GetNamespace(), request.GetSettings(), h.config)
	if err != nil {
		return nil, err
	}
	if settings.GetSecretArn() != request.GetSecretArn() {
		return nil, serviceerror.NewInvalidArgument("secret ARN does not match the settings")
	}

	_, err = chasm.StartExecution(
		ctx,
		chasm.ExecutionKey{NamespaceID: request.GetNamespaceId(), BusinessID: request.GetSecretArn()},
		newRotation,
		settings,
		chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyAllowDuplicate, chasm.BusinessIDConflictPolicyFail),
		chasm.WithRequestID(request.GetRequestId()),
	)
	if _, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err); ok {
		return nil, serviceerror.NewAlreadyExistsf("a credential rotation already exists for secret %s", request.GetSecretArn())
	}
	if err != nil {
		return nil, err
	}
	info, err := readRotation(ctx, request)
	if err != nil {
		return nil, err
	}
	return &credentialrotationpb.CreateRotationResponse{Info: info}, nil
}

// DescribeRotation reads a rotation. A deleted rotation can be read until its retention ends.
func (h *handler) DescribeRotation(
	ctx context.Context,
	request *credentialrotationpb.DescribeRotationRequest,
) (*credentialrotationpb.DescribeRotationResponse, error) {
	info, err := readRotation(ctx, request)
	if err != nil {
		return nil, err
	}
	return &credentialrotationpb.DescribeRotationResponse{Info: info}, nil
}

// PauseRotation stops scheduled rotations. A rotation in progress continues.
func (h *handler) PauseRotation(
	ctx context.Context,
	request *credentialrotationpb.PauseRotationRequest,
) (*credentialrotationpb.PauseRotationResponse, error) {
	info, err := updateRotation(ctx, request, (*Rotation).pause)
	if err != nil {
		return nil, err
	}
	return &credentialrotationpb.PauseRotationResponse{Info: info}, nil
}

// UnpauseRotation resumes scheduled rotations and starts one if it is overdue.
func (h *handler) UnpauseRotation(
	ctx context.Context,
	request *credentialrotationpb.UnpauseRotationRequest,
) (*credentialrotationpb.UnpauseRotationResponse, error) {
	info, err := updateRotation(ctx, request, (*Rotation).unpause)
	if err != nil {
		return nil, err
	}
	return &credentialrotationpb.UnpauseRotationResponse{Info: info}, nil
}

// RotateNow creates a key at once, or retries the pending key. A retry of a request that already succeeded only reads
// the rotation.
func (h *handler) RotateNow(
	ctx context.Context,
	request *credentialrotationpb.RotateNowRequest,
) (*credentialrotationpb.RotateNowResponse, error) {
	info, err := updateRotation(ctx, request, (*Rotation).rotateNow, chasm.WithRequestID(request.GetRequestId()))
	if errors.Is(err, chasm.ErrRequestIDAlreadyUsed) {
		info, err = readRotation(ctx, request)
	}
	if err != nil {
		return nil, err
	}
	return &credentialrotationpb.RotateNowResponse{Info: info}, nil
}

// DeleteRotation closes a rotation. Deleting it again only reads it. The secret and issued keys are left alone.
func (h *handler) DeleteRotation(
	ctx context.Context,
	request *credentialrotationpb.DeleteRotationRequest,
) (*credentialrotationpb.DeleteRotationResponse, error) {
	info, err := updateRotation(ctx, request, (*Rotation).requestDelete)
	if err != nil {
		return nil, err
	}
	return &credentialrotationpb.DeleteRotationResponse{Info: info}, nil
}

type rotationRequest interface {
	GetNamespaceId() string
	GetSecretArn() string
}

func rotationRef(request rotationRequest) chasm.ComponentRef {
	return chasm.NewComponentRef[*Rotation](chasm.ExecutionKey{
		NamespaceID: request.GetNamespaceId(),
		BusinessID:  request.GetSecretArn(),
	})
}

func readRotation(ctx context.Context, request rotationRequest) (*credentialrotationspb.CredentialRotationInfo, error) {
	info, err := chasm.ReadComponent(ctx, rotationRef(request), (*Rotation).describe, nil)
	return info, convertNotFound(err, request)
}

func updateRotation(
	ctx context.Context,
	request rotationRequest,
	update func(*Rotation, chasm.MutableContext, chasm.NoValue) (*credentialrotationspb.CredentialRotationInfo, error),
	opts ...chasm.TransitionOption,
) (*credentialrotationspb.CredentialRotationInfo, error) {
	info, _, err := chasm.UpdateComponent(ctx, rotationRef(request), update, nil, opts...)
	return info, convertNotFound(err, request)
}

// convertNotFound replaces the engine's error for a missing execution.
func convertNotFound(err error, request rotationRequest) error {
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return serviceerror.NewNotFoundf("credential rotation not found for secret %s", request.GetSecretArn())
	}
	return err
}
