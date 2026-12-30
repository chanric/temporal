package tdbg

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const testRotationSecretARN = "arn:aws:secretsmanager:us-west-2:123456789012:secret:worker-key-AbCdEf"

// credentialRotationTestClient records the last request and returns fixed results.
type credentialRotationTestClient struct {
	adminservice.AdminServiceClient
	request proto.Message
	info    *credentialrotationspb.CredentialRotationInfo
	err     error
}

func (c *credentialRotationTestClient) AdminClient(*cli.Context) adminservice.AdminServiceClient {
	return c
}

func (c *credentialRotationTestClient) WorkflowClient(*cli.Context) workflowservice.WorkflowServiceClient {
	panic("unimplemented")
}

func (c *credentialRotationTestClient) CreateCredentialRotation(_ context.Context, request *adminservice.CreateCredentialRotationRequest, _ ...grpc.CallOption) (*adminservice.CreateCredentialRotationResponse, error) {
	c.request = request
	return &adminservice.CreateCredentialRotationResponse{Info: c.info}, c.err
}

func (c *credentialRotationTestClient) DescribeCredentialRotation(_ context.Context, request *adminservice.DescribeCredentialRotationRequest, _ ...grpc.CallOption) (*adminservice.DescribeCredentialRotationResponse, error) {
	c.request = request
	return &adminservice.DescribeCredentialRotationResponse{Info: c.info}, c.err
}

func (c *credentialRotationTestClient) PauseCredentialRotation(_ context.Context, request *adminservice.PauseCredentialRotationRequest, _ ...grpc.CallOption) (*adminservice.PauseCredentialRotationResponse, error) {
	c.request = request
	return &adminservice.PauseCredentialRotationResponse{Info: c.info}, c.err
}

func (c *credentialRotationTestClient) UnpauseCredentialRotation(_ context.Context, request *adminservice.UnpauseCredentialRotationRequest, _ ...grpc.CallOption) (*adminservice.UnpauseCredentialRotationResponse, error) {
	c.request = request
	return &adminservice.UnpauseCredentialRotationResponse{Info: c.info}, c.err
}

func (c *credentialRotationTestClient) RotateCredentialNow(_ context.Context, request *adminservice.RotateCredentialNowRequest, _ ...grpc.CallOption) (*adminservice.RotateCredentialNowResponse, error) {
	c.request = request
	return &adminservice.RotateCredentialNowResponse{Info: c.info}, c.err
}

func (c *credentialRotationTestClient) DeleteCredentialRotation(_ context.Context, request *adminservice.DeleteCredentialRotationRequest, _ ...grpc.CallOption) (*adminservice.DeleteCredentialRotationResponse, error) {
	c.request = request
	return &adminservice.DeleteCredentialRotationResponse{Info: c.info}, c.err
}

func runCredentialRotationCommand(client ClientFactory, args ...string) (stdout string, stderr string, err error) {
	var stdoutBuffer, stderrBuffer bytes.Buffer
	app := NewCliApp(func(params *Params) {
		params.ClientFactory = client
		params.Writer = &stdoutBuffer
		params.ErrWriter = &stderrBuffer
	})
	app.ExitErrHandler = func(*cli.Context, error) {}
	err = app.Run(append([]string{"tdbg", "--namespace", "orders", "credential-rotation"}, args...))
	return stdoutBuffer.String(), stderrBuffer.String(), err
}

// testRotationInfo has a published key and a later key that was never published.
func testRotationInfo() *credentialrotationspb.CredentialRotationInfo {
	expirationTime := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	return &credentialrotationspb.CredentialRotationInfo{
		State:        credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF,
		CurrentKeyId: "key-1",
		Keys: []*credentialrotationspb.CredentialRotationKey{
			{KeyId: "key-1", ExpirationTime: timestamppb.New(expirationTime)},
			{KeyId: "key-2", ExpirationTime: timestamppb.New(expirationTime.Add(time.Hour))},
		},
		LatestExpirationTime: timestamppb.New(expirationTime.Add(time.Hour)),
	}
}

func requireRotationInfoOutput(t *testing.T, expected *credentialrotationspb.CredentialRotationInfo, stdout string) {
	t.Helper()
	printed := &credentialrotationspb.CredentialRotationInfo{}
	require.NoError(t, protojson.Unmarshal([]byte(stdout), printed))
	protorequire.ProtoEqual(t, expected, printed)
}

// The tests in this file don't run in parallel because cli/v2 changes shared flags in App.Run.

func TestCredentialRotationCreate(t *testing.T) {
	client := &credentialRotationTestClient{info: testRotationInfo()}
	stdout, stderr, err := runCredentialRotationCommand(client, "create",
		"--secret-arn", testRotationSecretARN,
		"--rotate-every", "24h",
		"--key-lifetime", "30h",
		"--role-arn", "arn:aws:iam::123456789012:role/rotation",
		"--external-id", "external-1",
		"--subject", "orders-worker",
	)
	require.NoError(t, err)
	require.Empty(t, stderr)
	requireRotationInfoOutput(t, client.info, stdout)
	protorequire.ProtoEqual(t, &adminservice.CreateCredentialRotationRequest{
		Namespace: "orders",
		Settings: &credentialrotationspb.CredentialRotationSettings{
			SecretArn:   testRotationSecretARN,
			RotateEvery: durationpb.New(24 * time.Hour),
			KeyLifetime: durationpb.New(30 * time.Hour),
			RoleArn:     "arn:aws:iam::123456789012:role/rotation",
			ExternalId:  "external-1",
			Subject:     "orders-worker",
		},
	}, client.request)
}

func TestCredentialRotationOptionalTiming(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		flags                    []string
		rotateEvery, keyLifetime *durationpb.Duration
	}{
		{name: "neither"},
		{name: "only rotate every", flags: []string{"--rotate-every", "720h"}, rotateEvery: durationpb.New(720 * time.Hour)},
		{name: "only key lifetime", flags: []string{"--key-lifetime", "720h"}, keyLifetime: durationpb.New(720 * time.Hour)},
		{name: "explicit zero", flags: []string{"--key-lifetime", "0s"}, keyLifetime: durationpb.New(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &credentialRotationTestClient{info: testRotationInfo()}
			args := append([]string{"create", "--secret-arn", testRotationSecretARN}, tc.flags...)
			_, _, err := runCredentialRotationCommand(client, args...)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, &adminservice.CreateCredentialRotationRequest{
				Namespace: "orders",
				Settings: &credentialrotationspb.CredentialRotationSettings{
					SecretArn: testRotationSecretARN, RotateEvery: tc.rotateEvery, KeyLifetime: tc.keyLifetime,
				},
			}, client.request)
		})
	}
}

func TestCredentialRotationCommands(t *testing.T) {
	for _, tc := range []struct {
		command string
		request proto.Message
		notice  string
	}{
		{
			command: "describe",
			request: &adminservice.DescribeCredentialRotationRequest{Namespace: "orders", SecretArn: testRotationSecretARN},
		},
		{
			command: "pause",
			request: &adminservice.PauseCredentialRotationRequest{Namespace: "orders", SecretArn: testRotationSecretARN},
			notice:  "Workers lose access at 2027-01-02T03:04:05Z unless the rotation is unpaused.\n",
		},
		{
			command: "unpause",
			request: &adminservice.UnpauseCredentialRotationRequest{Namespace: "orders", SecretArn: testRotationSecretARN},
		},
		{
			command: "rotate-now",
			request: &adminservice.RotateCredentialNowRequest{Namespace: "orders", SecretArn: testRotationSecretARN},
		},
		{
			command: "delete",
			request: &adminservice.DeleteCredentialRotationRequest{Namespace: "orders", SecretArn: testRotationSecretARN},
			notice:  "Workers can lose access from 2027-01-02T03:04:05Z. The last key expires at 2027-01-02T04:04:05Z.\n",
		},
	} {
		t.Run(tc.command, func(t *testing.T) {
			client := &credentialRotationTestClient{info: testRotationInfo()}
			stdout, stderr, err := runCredentialRotationCommand(client, tc.command, "--secret-arn", testRotationSecretARN)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, tc.request, client.request)
			requireRotationInfoOutput(t, client.info, stdout)
			require.Equal(t, tc.notice, stderr)

			client.info = &credentialrotationspb.CredentialRotationInfo{Keys: testRotationInfo().GetKeys()}
			stdout, stderr, err = runCredentialRotationCommand(client, tc.command, "--secret-arn", testRotationSecretARN)
			require.NoError(t, err)
			requireRotationInfoOutput(t, client.info, stdout)
			require.Empty(t, stderr)

			client.err = serviceerror.NewNotFound("no rotation")
			stdout, _, err = runCredentialRotationCommand(client, tc.command, "--secret-arn", testRotationSecretARN)
			require.ErrorContains(t, err, "no rotation")
			require.Empty(t, stdout)
		})
	}
}

func TestCredentialRotationDeleteNotice(t *testing.T) {
	expirationTime := testRotationInfo().GetKeys()[0].GetExpirationTime()
	for name, tc := range map[string]struct {
		info   *credentialrotationspb.CredentialRotationInfo
		notice string
	}{
		"one key": {
			info: &credentialrotationspb.CredentialRotationInfo{
				CurrentKeyId:         "key-1",
				Keys:                 testRotationInfo().GetKeys()[:1],
				LatestExpirationTime: expirationTime,
			},
			notice: "Workers lose access at 2027-01-02T03:04:05Z.\n",
		},
		"no published key": {
			info:   &credentialrotationspb.CredentialRotationInfo{LatestExpirationTime: expirationTime},
			notice: "The last key expires at 2027-01-02T03:04:05Z.\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, stderr, err := runCredentialRotationCommand(&credentialRotationTestClient{info: tc.info}, "delete", "--secret-arn", testRotationSecretARN)
			require.NoError(t, err)
			require.Equal(t, tc.notice, stderr)
		})
	}
}

func TestCredentialRotationMissingARN(t *testing.T) {
	for _, command := range []string{"create", "describe", "pause", "unpause", "rotate-now", "delete"} {
		client := &credentialRotationTestClient{}
		_, _, err := runCredentialRotationCommand(client, command)
		require.ErrorContains(t, err, "secret-arn", command)
		require.Nil(t, client.request)
	}
}
