package credentialrotation

import (
	"context"

	"go.temporal.io/api/workflowservice/v1"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/common/authorization"
	"google.golang.org/grpc"
)

// keyVerifier checks issued keys against this host's authorization settings. Any field may be nil.
type keyVerifier struct {
	claimMapper    authorization.ClaimMapper
	authorizer     authorization.Authorizer
	audienceMapper authorization.JWTAudienceMapper
}

// verifyKey returns an error if the server would refuse a worker that polls the namespace with the key.
func (v *keyVerifier) verifyKey(ctx context.Context, namespaceName string, token RedactedToken) error {
	request := &workflowservice.PollWorkflowTaskQueueRequest{Namespace: namespaceName}
	const method = workflowservice.WorkflowService_PollWorkflowTaskQueue_FullMethodName

	var claims *authorization.Claims
	if v.claimMapper != nil {
		authInfo := &authorization.AuthInfo{AuthToken: "Bearer " + token.Reveal()}
		if v.audienceMapper != nil {
			authInfo.Audience = v.audienceMapper.Audience(ctx, request, &grpc.UnaryServerInfo{FullMethod: method})
		}
		var err error
		claims, err = v.claimMapper.GetClaims(authInfo)
		if err != nil {
			return newRotationError(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_KEY_REFUSED, "")
		}
	}
	if v.authorizer == nil {
		return nil
	}
	result, err := v.authorizer.Authorize(ctx, claims, &authorization.CallTarget{
		APIName:   method,
		Namespace: namespaceName,
		Request:   request,
	})
	if err != nil || result.Decision != authorization.DecisionAllow {
		return newRotationError(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_KEY_REFUSED, "")
	}
	return nil
}
