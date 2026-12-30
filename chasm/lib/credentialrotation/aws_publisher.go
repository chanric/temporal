package credentialrotation

import (
	"context"
	"errors"
	"regexp"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
)

const (
	awsRoleSessionName = "temporal-credential-rotation"

	// awsCurrentLabel marks the version that readers of a secret get by default.
	awsCurrentLabel = "AWSCURRENT"
	// awsPendingLabel marks the version written last. Writing a version without a label would make it current.
	awsPendingLabel = "temporal-pending"
)

// awsErrorCode matches the names AWS uses for error codes.
var awsErrorCode = regexp.MustCompile(`^[A-Za-z]{1,64}$`)

type (
	awsConfigLoader func(ctx context.Context, region string) (aws.Config, error)

	// awsPublisher writes secrets to AWS Secrets Manager.
	awsPublisher struct {
		loadConfig awsConfigLoader
	}
)

var _ SecretPublisher = (*awsPublisher)(nil)

func newAWSPublisher(loadConfig awsConfigLoader) *awsPublisher {
	return &awsPublisher{loadConfig: loadConfig}
}

func loadDefaultAWSConfig(ctx context.Context, region string) (aws.Config, error) {
	return config.LoadDefaultConfig(ctx, config.WithRegion(region))
}

// PublishSecret makes the token the current version of the secret. Its errors never hold text returned by AWS other
// than the error code.
func (p *awsPublisher) PublishSecret(
	ctx context.Context,
	request PublishSecretRequest,
	confirm func(context.Context) error,
) error {
	client, err := p.newClient(ctx, request)
	if err != nil {
		return err
	}
	secret, err := client.DescribeSecret(ctx, &secretsmanager.DescribeSecretInput{SecretId: aws.String(request.SecretARN)})
	if err != nil {
		return newAWSError(ctx, err, secretFailureType(awsCode(err)))
	}
	if err := confirm(ctx); err != nil {
		return err
	}
	// Write the token even if its version is already current, so that AWS reports a token that has changed.
	written, err := client.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{
		SecretId:           aws.String(request.SecretARN),
		ClientRequestToken: aws.String(request.RequestToken),
		SecretString:       aws.String(request.Token.Reveal()),
		VersionStages:      []string{awsPendingLabel},
	})
	if err != nil {
		return newAWSError(ctx, err, secretFailureType(awsCode(err)))
	}
	currentVersionID := versionWithLabel(secret.VersionIdsToStages, awsCurrentLabel)
	// AWS makes the first version of a secret current by itself.
	if aws.ToString(currentVersionID) == request.RequestToken || slices.Contains(written.VersionStages, awsCurrentLabel) {
		return nil
	}
	// AWS refuses the move if the label is no longer on the version found above.
	_, err = client.UpdateSecretVersionStage(ctx, &secretsmanager.UpdateSecretVersionStageInput{
		SecretId:            aws.String(request.SecretARN),
		VersionStage:        aws.String(awsCurrentLabel),
		MoveToVersionId:     aws.String(request.RequestToken),
		RemoveFromVersionId: currentVersionID,
	})
	if err != nil {
		return newAWSError(ctx, err, secretFailureType(awsCode(err)))
	}
	return nil
}

// versionWithLabel returns the ID of the version that has the label, or nil.
func versionWithLabel(labelsByVersionID map[string][]string, label string) *string {
	for versionID, labels := range labelsByVersionID {
		if slices.Contains(labels, label) {
			return aws.String(versionID)
		}
	}
	return nil
}

// newClient returns a client for the secret's region that uses the requested role.
func (p *awsPublisher) newClient(ctx context.Context, request PublishSecretRequest) (*secretsmanager.Client, error) {
	secretARN, err := arn.Parse(request.SecretARN)
	if err != nil {
		return nil, newAWSError(ctx, nil, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_SECRET_NOT_FOUND)
	}
	cfg, err := p.loadConfig(ctx, secretARN.Region)
	if err != nil {
		return nil, newAWSError(ctx, err, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ASSUME_ROLE)
	}
	if request.RoleARN != "" {
		cfg.Credentials = stscreds.NewAssumeRoleProvider(
			sts.NewFromConfig(cfg),
			request.RoleARN,
			func(o *stscreds.AssumeRoleOptions) {
				o.RoleSessionName = awsRoleSessionName
				if request.ExternalID != "" {
					o.ExternalID = aws.String(request.ExternalID)
				}
			},
		)
	}
	// Get the credentials first, so that a role failure is not reported as a failure to write the secret.
	// The AssumeRole call must end with ctx, so no write can start after the attempt times out.
	creds, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return nil, newAWSError(ctx, err, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ASSUME_ROLE)
	}
	cfg.Credentials = credentials.StaticCredentialsProvider{Value: creds}
	return secretsmanager.NewFromConfig(cfg), nil
}

func secretFailureType(code string) credentialrotationspb.CredentialRotationFailureType {
	switch code {
	case "ResourceExistsException":
		return credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT
	case "ResourceNotFoundException":
		return credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_SECRET_NOT_FOUND
	case "AccessDeniedException":
		return credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED
	case "ThrottlingException", "LimitExceededException":
		return credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_THROTTLED
	default:
		return credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_OTHER
	}
}

func newAWSError(
	ctx context.Context,
	err error,
	failureType credentialrotationspb.CredentialRotationFailureType,
) *rotationError {
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
		return newRotationError(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_TIMEOUT, "")
	}
	return newRotationError(failureType, awsCode(err))
}

// awsCode returns the AWS error code of err, or an empty string if there is none.
func awsCode(err error) string {
	apiErr, ok := errors.AsType[smithy.APIError](err)
	if !ok || !awsErrorCode.MatchString(apiErr.ErrorCode()) {
		return ""
	}
	return apiErr.ErrorCode()
}
