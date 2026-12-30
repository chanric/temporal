package credentialrotation

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	credentialrotationpb "go.temporal.io/server/chasm/lib/credentialrotation/gen/credentialrotationpb/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/types/known/durationpb"
)

// handlerTest calls the internal service against a test engine.
type handlerTest struct {
	*testing.T
	ctx        context.Context
	handler    *handler
	engine     *chasmtest.Engine
	timeSource *clock.EventTimeSource
}

func newHandlerTest(t *testing.T) *handlerTest {
	t.Helper()
	handlerConfig := testConfig()
	handlerConfig.Enabled = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	h := newHandler(handlerConfig)
	registry := chasm.NewRegistry(log.NewNoopLogger())
	require.NoError(t, registry.Register(&chasm.CoreLibrary{}))
	require.NoError(t, registry.Register(newLibrary(handlerConfig, h, &rotateTaskHandler{})))
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(testStart)
	engine := chasmtest.NewEngine(t, registry, chasmtest.WithTimeSource(timeSource), chasmtest.WithNamespaceName(testNamespaceID, testNamespace))
	return &handlerTest{
		T:          t,
		ctx:        chasm.NewEngineContext(t.Context(), engine),
		handler:    h,
		engine:     engine,
		timeSource: timeSource,
	}
}

func (ht *handlerTest) create(requestID string) (*credentialrotationspb.CredentialRotationInfo, error) {
	response, err := ht.handler.CreateRotation(ht.ctx, &credentialrotationpb.CreateRotationRequest{
		NamespaceId: testNamespaceID,
		SecretArn:   testSecretARN,
		Namespace:   testNamespace,
		RequestId:   requestID,
		Settings:    testSettings(),
	})
	return response.GetInfo(), err
}

// publish records success for the running attempt.
func (ht *handlerTest) publish() {
	ht.Helper()
	_, _, err := chasm.UpdateComponent(ht.ctx, ht.ref(), func(r *Rotation, ctx chasm.MutableContext, _ chasm.NoValue) (bool, error) {
		return r.recordAttempt(ctx, attemptResult{keyID: r.GetPendingKeyId(), attempt: r.GetAttempt()})
	}, nil)
	require.NoError(ht, err)
}

func (ht *handlerTest) ref() chasm.ComponentRef {
	return chasm.NewComponentRef[*Rotation](chasm.ExecutionKey{NamespaceID: testNamespaceID, BusinessID: testSecretARN})
}

type rotationCall func(ctx context.Context) (*credentialrotationspb.CredentialRotationInfo, error)

// calls returns every method except create, by name.
func (ht *handlerTest) calls() map[string]rotationCall {
	return map[string]rotationCall{
		"describe": func(ctx context.Context) (*credentialrotationspb.CredentialRotationInfo, error) {
			response, err := ht.handler.DescribeRotation(ctx, &credentialrotationpb.DescribeRotationRequest{NamespaceId: testNamespaceID, SecretArn: testSecretARN})
			return response.GetInfo(), err
		},
		"pause": func(ctx context.Context) (*credentialrotationspb.CredentialRotationInfo, error) {
			response, err := ht.handler.PauseRotation(ctx, &credentialrotationpb.PauseRotationRequest{NamespaceId: testNamespaceID, SecretArn: testSecretARN})
			return response.GetInfo(), err
		},
		"unpause": func(ctx context.Context) (*credentialrotationspb.CredentialRotationInfo, error) {
			response, err := ht.handler.UnpauseRotation(ctx, &credentialrotationpb.UnpauseRotationRequest{NamespaceId: testNamespaceID, SecretArn: testSecretARN})
			return response.GetInfo(), err
		},
		"rotate now": func(ctx context.Context) (*credentialrotationspb.CredentialRotationInfo, error) {
			response, err := ht.handler.RotateNow(ctx, &credentialrotationpb.RotateNowRequest{NamespaceId: testNamespaceID, SecretArn: testSecretARN})
			return response.GetInfo(), err
		},
		"delete": func(ctx context.Context) (*credentialrotationspb.CredentialRotationInfo, error) {
			response, err := ht.handler.DeleteRotation(ctx, &credentialrotationpb.DeleteRotationRequest{NamespaceId: testNamespaceID, SecretArn: testSecretARN})
			return response.GetInfo(), err
		},
	}
}

func (ht *handlerTest) call(name string) *credentialrotationspb.CredentialRotationInfo {
	ht.Helper()
	info, err := ht.calls()[name](ht.ctx)
	require.NoError(ht, err)
	return info
}

func TestCreateRotation(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ht := newHandlerTest(t)
		info, err := ht.create("request-1")
		require.NoError(t, err)
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, info.GetState())
		require.Equal(t, testSecretARN, info.GetSettings().GetSecretArn())
		require.Len(t, info.GetKeys(), 1)
	})
	t.Run("defaults are fixed at creation", func(t *testing.T) {
		t.Parallel()
		ht := newHandlerTest(t)
		config := ht.handler.config
		config.MinInterval = dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Minute)
		config.MinOverlap = dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Minute)
		config.DefaultKeyLifetime = dynamicconfig.GetDurationPropertyFnFilteredByNamespace(5 * time.Minute)
		config.DefaultRotateAtPercent = dynamicconfig.GetIntPropertyFnFilteredByNamespace(60)
		settings := testSettings()
		settings.RotateEvery, settings.KeyLifetime = nil, nil
		response, err := ht.handler.CreateRotation(ht.ctx, &credentialrotationpb.CreateRotationRequest{
			NamespaceId: testNamespaceID, SecretArn: testSecretARN, Namespace: testNamespace, Settings: settings,
		})
		require.NoError(t, err)
		want := testSettings()
		want.RotateEvery, want.KeyLifetime = durationpb.New(3*time.Minute), durationpb.New(5*time.Minute)
		protorequire.ProtoEqual(t, want, response.GetInfo().GetSettings())
		config.DefaultKeyLifetime = dynamicconfig.GetDurationPropertyFnFilteredByNamespace(10 * time.Hour)
		config.DefaultRotateAtPercent = dynamicconfig.GetIntPropertyFnFilteredByNamespace(80)
		ht.publish()
		info := ht.call("describe")
		protorequire.ProtoEqual(t, want, info.GetSettings())
		require.Equal(t, testStart.Add(3*time.Minute), info.GetNextRotationTime().AsTime())
		require.Equal(t, testStart.Add(5*time.Minute), info.GetKeys()[0].GetExpirationTime().AsTime())
	})
	t.Run("retried request", func(t *testing.T) {
		t.Parallel()
		ht := newHandlerTest(t)
		first, err := ht.create("request-1")
		require.NoError(t, err)
		second, err := ht.create("request-1")
		require.NoError(t, err)
		require.Equal(t, first.GetKeys()[0].GetKeyId(), second.GetKeys()[0].GetKeyId())
	})
	t.Run("already exists", func(t *testing.T) {
		t.Parallel()
		ht := newHandlerTest(t)
		_, err := ht.create("request-1")
		require.NoError(t, err)
		_, err = ht.create("request-2")
		require.ErrorAs(t, err, new(*serviceerror.AlreadyExists))
	})
	t.Run("disabled", func(t *testing.T) {
		t.Parallel()
		ht := newHandlerTest(t)
		ht.handler.config.Enabled = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
		_, err := ht.create("request-1")
		require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
	})
	t.Run("invalid settings", func(t *testing.T) {
		t.Parallel()
		ht := newHandlerTest(t)
		settings := testSettings()
		settings.RotateEvery = durationpb.New(time.Second)
		_, err := ht.handler.CreateRotation(ht.ctx, &credentialrotationpb.CreateRotationRequest{
			NamespaceId: testNamespaceID, SecretArn: testSecretARN, Namespace: testNamespace, Settings: settings,
		})
		require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	})
	t.Run("mismatched ARN", func(t *testing.T) {
		t.Parallel()
		ht := newHandlerTest(t)
		_, err := ht.handler.CreateRotation(ht.ctx, &credentialrotationpb.CreateRotationRequest{
			NamespaceId: testNamespaceID, SecretArn: testSecretARN + "x", Namespace: testNamespace, Settings: testSettings(),
		})
		require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	})
	t.Run("after delete", func(t *testing.T) {
		t.Parallel()
		ht := newHandlerTest(t)
		first, err := ht.create("request-1")
		require.NoError(t, err)
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED, ht.call("delete").GetState())
		second, err := ht.create("request-2")
		require.NoError(t, err)
		require.NotEqual(t, first.GetKeys()[0].GetKeyId(), second.GetKeys()[0].GetKeyId())
	})
}

func TestRotateNowRequestID(t *testing.T) {
	t.Parallel()
	ht := newHandlerTest(t)
	_, err := ht.create("create")
	require.NoError(t, err)
	ht.publish()
	rotateNow := func(requestID string) (*credentialrotationspb.CredentialRotationInfo, error) {
		response, err := ht.handler.RotateNow(ht.ctx, &credentialrotationpb.RotateNowRequest{
			NamespaceId: testNamespaceID, SecretArn: testSecretARN, RequestId: requestID,
		})
		return response.GetInfo(), err
	}

	first, err := rotateNow("request-1")
	require.NoError(t, err)
	require.Len(t, first.GetKeys(), 2)
	retried, err := rotateNow("request-1")
	require.NoError(t, err)
	protorequire.ProtoEqual(t, first, retried)
	_, err = rotateNow("request-2")
	require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))

	ht.publish()
	retried, err = rotateNow("request-1")
	require.NoError(t, err)
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED, retried.GetState())
	require.Len(t, retried.GetKeys(), 2)
	// A request that was refused can be retried with the same ID.
	second, err := rotateNow("request-2")
	require.NoError(t, err)
	require.Len(t, second.GetKeys(), 3)
}

func TestExistingRotationWhenDisabled(t *testing.T) {
	t.Parallel()
	ht := newHandlerTest(t)
	_, err := ht.create("request-1")
	require.NoError(t, err)
	ht.handler.config.Enabled = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
	ht.publish()

	require.True(t, ht.call("pause").GetPaused())
	require.False(t, ht.call("unpause").GetPaused())
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, ht.call("rotate now").GetState())
	ht.publish()
	ht.timeSource.Advance(testInterval)
	_, err = ht.engine.FirePureTasks(ht.ref(), ht.timeSource.Now())
	require.NoError(t, err)
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, ht.call("describe").GetState())
}

func TestMissingRotation(t *testing.T) {
	t.Parallel()
	ht := newHandlerTest(t)
	for name, call := range ht.calls() {
		_, err := call(ht.ctx)
		require.ErrorAs(t, err, new(*serviceerror.NotFound), name)
		require.ErrorContains(t, err, "credential rotation not found", name)
	}
}
