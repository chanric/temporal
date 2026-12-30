package credentialrotation

import (
	"context"
	"errors"
	"fmt"

	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
)

// rotationError is a failure that is safe to save and log. It leaves out its cause, which may hold the API key.
type rotationError struct {
	failureType credentialrotationspb.CredentialRotationFailureType
	code        string
	message     string
}

func (e *rotationError) Error() string {
	if e.code == "" {
		return e.message
	}
	return fmt.Sprintf("%s (%s)", e.message, e.code)
}

func newRotationError(failureType credentialrotationspb.CredentialRotationFailureType, code string) *rotationError {
	return &rotationError{failureType: failureType, code: code, message: failureMessage(failureType)}
}

func failureMessage(failureType credentialrotationspb.CredentialRotationFailureType) string {
	switch failureType {
	case credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ASSUME_ROLE:
		return "AWS credentials could not be obtained or the role could not be assumed"
	case credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED:
		return "AWS denied access to the secret"
	case credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_SECRET_NOT_FOUND:
		return "secret was not found"
	case credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT:
		return "key ID was already used to write a different value"
	case credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_THROTTLED:
		return "AWS limited the request rate or the number of secret versions"
	case credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_TIMEOUT:
		return "attempt timed out"
	case credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_KEY_REFUSED:
		return "server would refuse the issued key, check the signing key, JWKS, audience and permissions settings"
	default:
		return "attempt failed"
	}
}

// failureFromError converts err to a failure that is safe to save. It drops the text of unknown errors.
func failureFromError(ctx context.Context, err error) *credentialrotationspb.CredentialRotationFailure {
	rotationErr, ok := errors.AsType[*rotationError](err)
	switch {
	case ok:
	case ctx.Err() != nil:
		rotationErr = newRotationError(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_TIMEOUT, "")
	default:
		rotationErr = newRotationError(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_OTHER, "")
	}
	return &credentialrotationspb.CredentialRotationFailure{
		Type:    rotationErr.failureType,
		Code:    rotationErr.code,
		Message: rotationErr.message,
	}
}
