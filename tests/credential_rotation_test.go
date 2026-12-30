package tests

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/credentialrotation"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	credentialRotationSecretARN    = "arn:aws:secretsmanager:us-west-2:123456789012:secret:worker-key-AbCdEf"
	credentialRotationSigningKeyID = "test-key-1"
	credentialRotationTaskQueue    = "credential-rotation"
)

// rotatedSecret stands in for the AWS secret. It keeps every published API key.
type rotatedSecret struct {
	mu         sync.Mutex
	apiKeys    []string
	publishErr error
	// block holds back one write until it is closed. blocked is closed when that write starts.
	block   chan struct{}
	blocked chan struct{}
}

func (s *rotatedSecret) publish(ctx context.Context, _ string, _ string, apiKey string) error {
	s.mu.Lock()
	block, blocked := s.block, s.blocked
	s.block, s.blocked = nil, nil
	s.mu.Unlock()
	if block != nil {
		close(blocked)
		select {
		case <-block:
			return errors.New("write was held back")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.publishErr != nil {
		return s.publishErr
	}
	s.apiKeys = append(s.apiKeys, apiKey)
	return nil
}

// blockNext holds back the next write, which then fails. The caller must close block.
func (s *rotatedSecret) blockNext() (block chan struct{}, blocked chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.block, s.blocked = make(chan struct{}), make(chan struct{})
	return s.block, s.blocked
}

func (s *rotatedSecret) setPublishErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.publishErr = err
}

func (s *rotatedSecret) published() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.apiKeys...)
}

// GetHeaders authenticates an SDK client with the latest API key.
func (s *rotatedSecret) GetHeaders(context.Context) (map[string]string, error) {
	apiKeys := s.published()
	if len(apiKeys) == 0 {
		return nil, errors.New("no API key was published")
	}
	return map[string]string{"authorization": "Bearer " + apiKeys[len(apiKeys)-1]}, nil
}

type CredentialRotationSuite struct {
	parallelsuite.Suite[*CredentialRotationSuite]
}

func TestCredentialRotationSuite(t *testing.T) {
	parallelsuite.Run(t, &CredentialRotationSuite{})
}

type credentialRotationTestEnv struct {
	*testcore.TestEnv
	t      *testing.T
	ctx    context.Context
	secret *rotatedSecret
}

// newTestEnv starts a cluster that checks API keys. Requests without a key act as an administrator.
func (s *CredentialRotationSuite) newTestEnv(opts ...testcore.TestOption) *credentialRotationTestEnv {
	t := s.T()
	t.Helper()
	keyFile, jwksFile := newCredentialRotationSigningKey(t)
	env := &credentialRotationTestEnv{
		TestEnv: testcore.NewEnv(t, append([]testcore.TestOption{
			testcore.WithDedicatedCluster(),
			testcore.WithDynamicConfig(credentialrotation.Enabled, true),
			testcore.WithDynamicConfig(credentialrotation.SigningKeyFile, keyFile),
			testcore.WithDynamicConfig(credentialrotation.SigningKeyID, credentialRotationSigningKeyID),
			testcore.WithDynamicConfig(credentialrotation.MinInterval, time.Second),
			testcore.WithDynamicConfig(credentialrotation.MinOverlap, time.Second),
			testcore.WithDynamicConfig(credentialrotation.RequireRoleAndExternalID, false),
		}, opts...)...),
		t:      t,
		ctx:    s.Context(),
		secret: &rotatedSecret{},
	}

	authConfig := &config.Authorization{JWTKeyProvider: config.JWTKeyProvider{KeySourceURIs: []string{"file://" + jwksFile}}}
	keyProvider := authorization.NewDefaultTokenKeyProvider(authConfig, log.NewNoopLogger())
	t.Cleanup(keyProvider.Close)
	claimMapper := authorization.NewDefaultJWTClaimMapper(keyProvider, authConfig, log.NewNoopLogger())
	env.SetOnGetClaims(claimMapper.GetClaims)
	authorizer := authorization.NewDefaultAuthorizer()
	env.SetOnAuthorize(func(ctx context.Context, claims *authorization.Claims, target *authorization.CallTarget) (authorization.Result, error) {
		if claims == nil {
			return authorization.Result{Decision: authorization.DecisionAllow}, nil
		}
		return authorizer.Authorize(ctx, claims, target)
	})
	env.InjectHook(testhooks.NewHook(testhooks.CredentialRotationPublishSecret, env.secret.publish))
	return env
}

// newCredentialRotationSigningKey writes a private key and the JWKS file that verifies its signatures.
func newCredentialRotationSigningKey(t *testing.T) (keyFile string, jwksFile string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	dir := t.TempDir()
	keyFile = filepath.Join(dir, "private-key.pem")
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	}), 0o600))

	jwks, err := json.Marshal(map[string]any{"keys": []map[string]any{{
		"kty": "RSA",
		"use": "sig",
		"alg": "RS256",
		"kid": credentialRotationSigningKeyID,
		"n":   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}}})
	require.NoError(t, err)
	jwksFile = filepath.Join(dir, "jwks.json")
	require.NoError(t, os.WriteFile(jwksFile, jwks, 0o600))
	return keyFile, jwksFile
}

func (env *credentialRotationTestEnv) createRequest(rotateEvery, keyLifetime time.Duration) *adminservice.CreateCredentialRotationRequest {
	return &adminservice.CreateCredentialRotationRequest{
		Namespace: env.Namespace().String(),
		Settings: &credentialrotationspb.CredentialRotationSettings{
			SecretArn:   credentialRotationSecretARN,
			RotateEvery: durationpb.New(rotateEvery),
			KeyLifetime: durationpb.New(keyLifetime),
		},
	}
}

// create starts a rotation and waits for its first key. The rotation is deleted before the publish hook is removed.
func (env *credentialRotationTestEnv) create(rotateEvery, keyLifetime time.Duration) *credentialrotationspb.CredentialRotationInfo {
	env.t.Helper()
	response, err := env.AdminClient().CreateCredentialRotation(env.ctx, env.createRequest(rotateEvery, keyLifetime))
	require.NoError(env.t, err)
	env.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(env.t.Context()), 10*time.Second)
		defer cancel()
		_, err := env.delete(ctx)
		if !errors.As(err, new(*serviceerror.NamespaceNotFound)) {
			require.NoError(env.t, err)
		}
	})
	env.waitForKeys(1, 10*time.Second)
	return response.GetInfo()
}

func (env *credentialRotationTestEnv) delete(ctx context.Context) (*adminservice.DeleteCredentialRotationResponse, error) {
	return env.AdminClient().DeleteCredentialRotation(ctx, &adminservice.DeleteCredentialRotationRequest{
		Namespace: env.Namespace().String(),
		SecretArn: credentialRotationSecretARN,
	})
}

func (env *credentialRotationTestEnv) waitForKeys(count int, timeout time.Duration) {
	env.t.Helper()
	await.Require(env.ctx, env.t, func(t *await.T) {
		require.GreaterOrEqual(t, len(env.secret.published()), count)
	}, await.Timeout(timeout))
}

func (env *credentialRotationTestEnv) describe(t require.TestingT) *credentialrotationspb.CredentialRotationInfo {
	response, err := env.AdminClient().DescribeCredentialRotation(env.ctx, &adminservice.DescribeCredentialRotationRequest{
		Namespace: env.Namespace().String(),
		SecretArn: credentialRotationSecretARN,
	})
	require.NoError(t, err)
	return response.GetInfo()
}

// startWorker starts a worker that authenticates with the published API keys.
func (env *credentialRotationTestEnv) startWorker() {
	env.t.Helper()
	client, err := sdkclient.Dial(sdkclient.Options{
		HostPort:        env.FrontendGRPCAddress(),
		Namespace:       env.Namespace().String(),
		HeadersProvider: env.secret,
		Logger:          log.NewSdkLogger(env.Logger),
	})
	require.NoError(env.t, err)
	env.t.Cleanup(client.Close)
	worker := sdkworker.New(client, credentialRotationTaskQueue, sdkworker.Options{})
	worker.RegisterWorkflowWithOptions(credentialRotationWorkflow, workflow.RegisterOptions{Name: "credential-rotation"})
	require.NoError(env.t, worker.Start())
	env.t.Cleanup(worker.Stop)
}

func credentialRotationWorkflow(ctx workflow.Context) error {
	return workflow.Sleep(ctx, 100*time.Millisecond)
}

// runWorkflow runs one workflow. It fails if the worker doesn't complete it in time.
func (env *credentialRotationTestEnv) runWorkflow(ctx context.Context) error {
	run, err := env.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		TaskQueue:                credentialRotationTaskQueue,
		WorkflowExecutionTimeout: 10 * time.Second,
	}, "credential-rotation")
	if err != nil {
		return err
	}
	return run.Get(ctx, nil)
}

func (env *credentialRotationTestEnv) callWithKey(apiKey string) error {
	ctx := metadata.AppendToOutgoingContext(env.ctx, "authorization", "Bearer "+apiKey)
	_, err := env.FrontendClient().CountWorkflowExecutions(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Namespace: env.Namespace().String(),
	})
	return err
}

func (s *CredentialRotationSuite) TestWorkerSurvivesRotations() {
	t := s.T()
	env := s.newTestEnv()
	created := env.create(8*time.Second, 14*time.Second)
	env.startWorker()

	workflowCtx, stopWorkflows := context.WithCancel(env.ctx)
	defer stopWorkflows()
	workflowResult := make(chan error, 1)
	completed := 0
	go func() {
		for workflowCtx.Err() == nil {
			if err := env.runWorkflow(workflowCtx); err != nil {
				if workflowCtx.Err() == nil {
					workflowResult <- err
				}
				break
			}
			completed++
		}
		close(workflowResult)
	}()

	env.waitForKeys(4, 40*time.Second)
	firstExpirationTime := created.GetKeys()[0].GetExpirationTime().AsTime()
	await.RequireTrue(t, func() bool { return time.Now().After(firstExpirationTime) }, await.Timeout(20*time.Second))
	apiKeys := env.secret.published()
	require.ErrorAs(t, env.callWithKey(apiKeys[0]), new(*serviceerror.PermissionDenied))
	require.NoError(t, env.callWithKey(apiKeys[len(apiKeys)-1]))

	stopWorkflows()
	require.NoError(t, await.Rcv(t, workflowResult))
	require.Greater(t, completed, 10)

	await.Require(env.ctx, t, func(t *await.T) {
		info := env.describe(t)
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED, info.GetState())
		require.NotEmpty(t, info.GetCurrentKeyId())
		require.NotEqual(t, created.GetKeys()[0].GetKeyId(), info.GetCurrentKeyId())
		require.LessOrEqual(t, len(info.GetKeys()), 2)
		infoJSON, err := protojson.Marshal(info)
		require.NoError(t, err)
		for _, apiKey := range env.secret.published() {
			require.NotContains(t, string(infoJSON), apiKey)
		}
	}, await.Timeout(10*time.Second))
}

func (s *CredentialRotationSuite) TestRecoversFromPublishFailure() {
	t := s.T()
	env := s.newTestEnv()
	env.create(40*time.Second, 70*time.Second)
	env.startWorker()
	await.Require(env.ctx, t, func(t *await.T) {
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED, env.describe(t).GetState())
	}, await.Timeout(10*time.Second))

	env.secret.setPublishErr(errors.New("secret store is down"))
	_, err := env.AdminClient().RotateCredentialNow(env.ctx, &adminservice.RotateCredentialNowRequest{
		Namespace: env.Namespace().String(),
		SecretArn: credentialRotationSecretARN,
	})
	require.NoError(t, err)
	await.Require(env.ctx, t, func(t *await.T) {
		info := env.describe(t)
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF, info.GetState())
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_OTHER, info.GetLastFailure().GetType())
	}, await.Timeout(10*time.Second))
	require.NoError(t, env.runWorkflow(env.ctx))
	require.Len(t, env.secret.published(), 1)

	env.secret.setPublishErr(nil)
	env.waitForKeys(2, 15*time.Second)
	require.NoError(t, env.callWithKey(env.secret.published()[1]))
}

func (s *CredentialRotationSuite) TestRecreateDuringAttempt() {
	t := s.T()
	env := s.newTestEnv()
	block, blocked := env.secret.blockNext()
	_, err := env.AdminClient().CreateCredentialRotation(env.ctx, env.createRequest(time.Hour, 90*time.Minute))
	require.NoError(t, err)
	await.Rcv(t, blocked)

	for range 2 {
		response, err := env.delete(env.ctx)
		require.NoError(t, err)
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED, response.GetInfo().GetState())
	}

	created := env.create(time.Hour, 90*time.Minute)
	close(block)
	await.Require(env.ctx, t, func(t *await.T) {
		info := env.describe(t)
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED, info.GetState())
		require.Equal(t, created.GetKeys()[0].GetKeyId(), info.GetCurrentKeyId())
	}, await.Timeout(10*time.Second))
}

func (s *CredentialRotationSuite) TestNamespaceDeletionRemovesRotation() {
	// Concurrent namespace deletions in one process race on the deletion workflow's shared retry policy.
	for name, useChasmDelete := range map[string]bool{"ForceDelete": false, "ChasmDelete": true} {
		s.RunSequential(name, func(s *CredentialRotationSuite) {
			s.runNamespaceDeletionTest(useChasmDelete)
		})
	}
}

func (s *CredentialRotationSuite) runNamespaceDeletionTest(useChasmDelete bool) {
	t := s.T()
	env := s.newTestEnv(
		testcore.WithWorkerService("delete namespace workflow"),
		testcore.WithDynamicConfig(dynamicconfig.DeleteNamespaceUseChasmDeleteExecution, useChasmDelete),
	)
	env.create(time.Hour, 90*time.Minute)

	namespaceID := env.NamespaceID().String()
	archetypeID := chasm.GenerateTypeID(credentialrotation.Archetype)
	shardID := common.WorkflowIDToHistoryShard(
		namespaceID, credentialRotationSecretARN, env.GetTestClusterConfig().HistoryConfig.NumHistoryShards,
	)
	executionManager := env.GetTestCluster().ExecutionManager()
	current, err := executionManager.GetCurrentExecution(env.ctx, &persistence.GetCurrentExecutionRequest{
		ShardID:     shardID,
		NamespaceID: namespaceID,
		WorkflowID:  credentialRotationSecretARN,
		ArchetypeID: archetypeID,
	})
	require.NoError(t, err)
	await.Require(env.ctx, t, func(t *await.T) {
		response, err := env.FrontendClient().ListWorkflowExecutions(env.ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: env.Namespace().String(),
			Query:     fmt.Sprintf("TemporalNamespaceDivision = '%d'", archetypeID),
		})
		require.NoError(t, err)
		require.Len(t, response.GetExecutions(), 1)
	}, testcore.AwaitESToSettle)

	_, err = env.OperatorClient().DeleteNamespace(env.ctx, &operatorservice.DeleteNamespaceRequest{
		Namespace: env.Namespace().String(),
	})
	require.NoError(t, err)
	await.Require(env.ctx, t, func(t *await.T) {
		_, err := env.FrontendClient().DescribeNamespace(env.ctx, &workflowservice.DescribeNamespaceRequest{Id: namespaceID})
		require.ErrorAs(t, err, new(*serviceerror.NamespaceNotFound))
	}, await.Timeout(30*time.Second))

	_, err = executionManager.GetWorkflowExecution(env.ctx, &persistence.GetWorkflowExecutionRequest{
		ShardID:     shardID,
		NamespaceID: namespaceID,
		WorkflowID:  credentialRotationSecretARN,
		RunID:       current.RunID,
		ArchetypeID: archetypeID,
	})
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
}
