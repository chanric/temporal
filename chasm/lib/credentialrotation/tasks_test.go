package credentialrotation

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	credentialrotationpb "go.temporal.io/server/chasm/lib/credentialrotation/gen/credentialrotationpb/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/encoding/protojson"
)

type fakeIssuer struct {
	requests []IssueKeyRequest
	err      error
}

func (f *fakeIssuer) IssueKey(_ context.Context, request IssueKeyRequest) (RedactedToken, error) {
	f.requests = append(f.requests, request)
	return NewRedactedToken(testToken), f.err
}

type fakePublisher struct {
	requests []PublishSecretRequest
	publish  func(ctx context.Context) error
}

func (f *fakePublisher) PublishSecret(ctx context.Context, request PublishSecretRequest, _ func(context.Context) error) error {
	f.requests = append(f.requests, request)
	if f.publish == nil {
		return nil
	}
	return f.publish(ctx)
}

// rotateTest runs rotate tasks against fakes and captures metrics and logs.
type rotateTest struct {
	*rotationTest
	issuer    *fakeIssuer
	publisher *fakePublisher
	handler   *rotateTaskHandler
	metrics   *metricstest.Capture
	logs      *observer.ObservedLogs
}

// fakeClaimMapper grants write access to the test namespace.
type fakeClaimMapper struct {
	err error
}

func (f *fakeClaimMapper) GetClaims(*authorization.AuthInfo) (*authorization.Claims, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &authorization.Claims{Namespaces: map[string]authorization.Role{testNamespace: authorization.RoleWriter}}, nil
}

func newRotateTest(t *testing.T) *rotateTest {
	t.Helper()
	issuer, publisher := &fakeIssuer{}, &fakePublisher{}
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	t.Cleanup(func() { metricsHandler.StopCapture(capture) })
	core, logs := observer.New(zap.DebugLevel)
	handler := newRotateTaskHandler(rotateTaskHandlerOptions{
		KeyIssuer:       issuer,
		SecretPublisher: publisher,
		ClaimMapper:     &fakeClaimMapper{},
		Authorizer:      authorization.NewDefaultAuthorizer(),
		MetricsHandler:  metricsHandler,
		Logger:          log.NewZapLogger(zap.New(core)),
		TestHooks:       testhooks.NewTestHooks(),
	})
	// The history service gives each execution a handler that is already tagged with its namespace.
	engineMetrics := chasmtest.WithMetricsHandler(metricsHandler.WithTags(metrics.NamespaceTag(testNamespace)))
	return &rotateTest{
		rotationTest: newRotationTestWithLibrary(t, newLibrary(testConfig(), nil, handler), engineMetrics),
		issuer:       issuer,
		publisher:    publisher,
		handler:      handler,
		metrics:      capture,
		logs:         logs,
	}
}

func (rt *rotateTest) task() *credentialrotationpb.RotateTask {
	state := rt.state()
	return &credentialrotationpb.RotateTask{KeyId: state.GetPendingKeyId(), Attempt: state.GetAttempt()}
}

func (rt *rotateTest) run(task *credentialrotationpb.RotateTask) (dropped bool, err error) {
	rt.Helper()
	rotation, err := chasm.ReadComponent(rt.ctx, rt.ref, func(r *Rotation, _ chasm.Context, _ chasm.NoValue) (*Rotation, error) {
		return r, nil
	}, nil)
	require.NoError(rt, err)
	attributes := chasm.TaskAttributes{Destination: testSecretARN}
	return chasmtest.ExecuteSideEffectTask(rt.ctx, rt.engine, rotation, rt.handler, attributes, task)
}

func (rt *rotateTest) requireRun() {
	rt.Helper()
	dropped, err := rt.run(rt.task())
	require.NoError(rt, err)
	require.False(rt, dropped)
}

func (rt *rotateTest) requireMetric(name string, tags map[string]string) {
	rt.Helper()
	recordings := rt.metrics.SnapshotMetric(name)
	require.Len(rt, recordings, 1)
	require.Equal(rt, int64(1), recordings[0].Value)
	for key, value := range tags {
		require.Equal(rt, value, recordings[0].Tags[key])
	}
}

func TestRotateSuccess(t *testing.T) {
	t.Parallel()
	rt := newRotateTest(t)
	keyID := rt.state().GetPendingKeyId()
	rt.requireRun()

	require.Equal(t, []IssueKeyRequest{{
		KeyID:          keyID,
		Namespace:      testNamespace,
		Subject:        "worker-key",
		IssueTime:      testStart,
		RefreshAfter:   testStart.Add(time.Hour),
		ExpirationTime: testStart.Add(80 * time.Minute),
	}}, rt.issuer.requests)
	require.Len(t, rt.publisher.requests, 1)
	request := rt.publisher.requests[0]
	require.Equal(t, testToken, request.Token.Reveal())
	request.Token = RedactedToken{}
	require.Equal(t, PublishSecretRequest{
		SecretARN:    testSecretARN,
		RoleARN:      testSettings().GetRoleArn(),
		ExternalID:   testSettings().GetExternalId(),
		RequestToken: keyID,
	}, request)

	state := rt.state()
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED, state.GetState())
	require.Equal(t, keyID, state.GetCurrentKeyId())
	require.True(t, rt.issuer.requests[0].RefreshAfter.Equal(state.GetNextRotationTime().AsTime()))
	rt.requireMetric("credential_rotation_published", map[string]string{"namespace": testNamespace})
	require.Empty(t, rt.metrics.SnapshotMetric("credential_rotation_failures"))
}

func TestRotateFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		setup    func(rt *rotateTest)
		expected *credentialrotationspb.CredentialRotationFailure
		tag      string
	}{
		{
			name: "publisher",
			setup: func(rt *rotateTest) {
				rt.publisher.publish = func(context.Context) error {
					return newRotationError(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED, "AccessDeniedException")
				}
			},
			expected: &credentialrotationspb.CredentialRotationFailure{
				Type:        credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED,
				Code:        "AccessDeniedException",
				Message:     "AWS denied access to the secret",
				FailureTime: at(0),
			},
			tag: "AccessDenied",
		},
		{
			name: "issuer",
			setup: func(rt *rotateTest) {
				rt.issuer.err = newSigningKeyError("signing key is not configured")
			},
			expected: &credentialrotationspb.CredentialRotationFailure{
				Type:        credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_SIGNING_KEY,
				Message:     "signing key is not configured",
				FailureTime: at(0),
			},
			tag: "SigningKey",
		},
		{
			name: "unknown error",
			setup: func(rt *rotateTest) {
				rt.publisher.publish = func(context.Context) error { return errors.New("unexpected detail") }
			},
			expected: &credentialrotationspb.CredentialRotationFailure{
				Type:        credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_OTHER,
				Message:     "attempt failed",
				FailureTime: at(0),
			},
			tag: "Other",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rt := newRotateTest(t)
			tc.setup(rt)
			rt.requireRun()
			state := rt.state()
			require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF, state.GetState())
			protorequire.ProtoEqual(t, tc.expected, state.GetLastFailure())
			rt.requireMetric("credential_rotation_failures", map[string]string{
				"namespace":    testNamespace,
				"failure_type": tc.tag,
			})
			require.Empty(t, rt.metrics.SnapshotMetric("credential_rotation_published"))
		})
	}
}

// failingUpdateEngine fails every update, as if the server stopped before saving.
type failingUpdateEngine struct {
	chasm.Engine
}

var errUpdateFailed = errors.New("update failed")

func (e *failingUpdateEngine) UpdateComponent(
	context.Context,
	chasm.ComponentRef,
	func(chasm.MutableContext, chasm.Component) error,
	...chasm.TransitionOption,
) ([]byte, error) {
	return nil, errUpdateFailed
}

// TestRotateRefusedKey checks that a key the server would refuse doesn't overwrite the working one.
func TestRotateRefusedKey(t *testing.T) {
	t.Parallel()
	rt := newRotateTest(t)
	rt.handler.verifier.claimMapper = &fakeClaimMapper{err: errors.New("bad token " + testToken)}
	rt.requireRun()

	require.Empty(t, rt.publisher.requests)
	info := rt.describe()
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF, info.GetState())
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_KEY_REFUSED, info.GetLastFailure().GetType())
	require.NotContains(t, info.String(), testToken)
	rt.requireMetric("credential_rotation_failures", map[string]string{"namespace": testNamespace, "failure_type": "KeyRefused"})
}

func TestRotateCrashAfterPublish(t *testing.T) {
	t.Parallel()
	rt := newRotateTest(t)
	task := rt.task()
	attributes := chasm.TaskAttributes{Destination: testSecretARN}
	failingCtx := chasm.NewEngineContext(t.Context(), &failingUpdateEngine{Engine: rt.engine})
	require.ErrorIs(t, rt.handler.Execute(failingCtx, rt.ref, attributes, task), errUpdateFailed)
	require.Empty(t, rt.metrics.SnapshotMetric("credential_rotation_published"))

	dropped, err := rt.run(task)
	require.NoError(t, err)
	require.False(t, dropped)
	require.Len(t, rt.publisher.requests, 2)
	require.Equal(t, rt.issuer.requests[0], rt.issuer.requests[1])
	require.Equal(t, rt.publisher.requests[0].RequestToken, rt.publisher.requests[1].RequestToken)
	state := rt.state()
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED, state.GetState())
	require.Len(t, state.GetKeys(), 1)
}

func TestRotateChangedSigningKey(t *testing.T) {
	t.Parallel()
	rt := newRotateTest(t)
	keyID := rt.state().GetPendingKeyId()
	rt.publisher.publish = func(context.Context) error {
		return newRotationError(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT, "ResourceExistsException")
	}
	rt.requireRun()
	state := rt.state()
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, state.GetState())
	require.NotEqual(t, keyID, state.GetPendingKeyId())
	rt.requireMetric("credential_rotation_pending_key_replaced", map[string]string{"namespace": testNamespace})
}

func TestReplacementTimerMetric(t *testing.T) {
	t.Parallel()
	rt := newRotateTest(t)
	rt.timeSource.Update(testStart.Add(testInterval))
	_, err := rt.engine.FirePureTasks(rt.ref, rt.timeSource.Now())
	require.NoError(t, err)
	rt.requireMetric("credential_rotation_pending_key_replaced", map[string]string{"namespace": testNamespace})
}

func TestRotateStaleKey(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		age  func(rt *rotateTest)
	}{
		{name: "replaced", age: func(rt *rotateTest) {
			rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT)
		}},
		{name: "one interval old", age: func(rt *rotateTest) {
			rt.timeSource.Update(testStart.Add(testInterval))
		}},
		{name: "deleted", age: func(rt *rotateTest) {
			rt.update((*Rotation).requestDelete)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rt := newRotateTest(t)
			task := rt.task()
			tc.age(rt)
			dropped, err := rt.run(task)
			require.NoError(t, err)
			require.True(t, dropped)

			// The state can also change between validation and execution.
			require.NoError(t, rt.handler.Execute(rt.ctx, rt.ref, chasm.TaskAttributes{Destination: testSecretARN}, task))
			require.Empty(t, rt.issuer.requests)
			require.Empty(t, rt.publisher.requests)
		})
	}
}

func TestRotateResultIgnoredAfterDelete(t *testing.T) {
	t.Parallel()
	rt := newRotateTest(t)
	rt.publisher.publish = func(context.Context) error {
		rt.update((*Rotation).requestDelete)
		return nil
	}
	rt.requireRun()
	rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED)
	require.Empty(t, rt.metrics.SnapshotMetric("credential_rotation_published"))
}

// interruptedPublisher runs a function once during a write to the secret.
type interruptedPublisher struct {
	SecretPublisher
	beforeLookup func()
	afterConfirm func()
}

func (p *interruptedPublisher) PublishSecret(
	ctx context.Context,
	request PublishSecretRequest,
	confirm func(context.Context) error,
) error {
	beforeLookup, afterConfirm := p.beforeLookup, p.afterConfirm
	p.beforeLookup, p.afterConfirm = nil, nil
	if beforeLookup != nil {
		beforeLookup()
	}
	return p.SecretPublisher.PublishSecret(ctx, request, func(ctx context.Context) error {
		err := confirm(ctx)
		if afterConfirm != nil {
			afterConfirm()
		}
		return err
	})
}

// TestLateAttemptKeepsNewerKey checks that an attempt still running after its key was replaced doesn't overwrite the
// new key.
func TestLateAttemptKeepsNewerKey(t *testing.T) {
	t.Parallel()
	replacements := map[string]func(rt *rotateTest){
		"rotation created again": func(rt *rotateTest) {
			rt.update((*Rotation).requestDelete)
			rt.create()
		},
		"pending key replaced": func(rt *rotateTest) {
			rt.moveTo(testInterval)
		},
	}
	for replacementName, replace := range replacements {
		for _, beforeLookup := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/before lookup %t", replacementName, beforeLookup), func(t *testing.T) {
				t.Parallel()
				rt := newRotateTest(t)
				fake := newFakeAWSWithSecret()
				publisher := &interruptedPublisher{SecretPublisher: newTestAWSPublisher(t, fake)}
				rt.handler.publisher = publisher
				oldKeyID := rt.state().GetPendingKeyId()
				publishNewKey := func() {
					replace(rt)
					rt.requireRun()
				}
				if beforeLookup {
					publisher.beforeLookup = publishNewKey
				} else {
					publisher.afterConfirm = publishNewKey
				}
				rt.requireRun()

				state := rt.state()
				require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED, state.GetState())
				require.NotEqual(t, oldKeyID, state.GetCurrentKeyId())
				require.Equal(t, state.GetCurrentKeyId(), fake.currentVersionID())
				// An attempt that ended before the lookup doesn't write at all.
				_, written := fake.values[oldKeyID]
				require.Equal(t, !beforeLookup, written)
			})
		}
	}
}

func TestRotateDeadline(t *testing.T) {
	t.Parallel()
	t.Run("limit", func(t *testing.T) {
		t.Parallel()
		rt := newRotateTest(t)
		rt.publisher.publish = func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > 8*time.Second {
				return errors.New("deadline is missing or too long")
			}
			return nil
		}
		rt.requireRun()
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED)
	})
	t.Run("exceeded", func(t *testing.T) {
		t.Parallel()
		rt := newRotateTest(t)
		rt.handler.attemptTimeout = 10 * time.Millisecond
		rt.publisher.publish = func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}
		rt.requireRun()
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_TIMEOUT, rt.state().GetLastFailure().GetType())
	})
}

func TestRotateUsesTestHook(t *testing.T) {
	t.Parallel()
	rt := newRotateTest(t)
	var published []string
	rt.handler.testHooks = testhooks.NewTestHooks()
	testhooks.Set(rt.handler.testHooks, testhooks.CredentialRotationPublishSecret, func(_ context.Context, secretARN, requestToken, value string) error {
		published = append(published, secretARN, requestToken, value)
		return nil
	}, namespace.ID(testNamespaceID))
	keyID := rt.state().GetPendingKeyId()
	rt.requireRun()
	require.Equal(t, []string{testSecretARN, keyID, testToken}, published)
	require.Empty(t, rt.publisher.requests)
}

func TestTokenNeverLeaks(t *testing.T) {
	t.Parallel()
	awsFailure := &fakeAWS{operations: map[string]http.HandlerFunc{
		"PutSecretValue": jsonError("InvalidRequestException", "bad value "+testToken),
	}}
	for _, tc := range []struct {
		name      string
		publisher func(t *testing.T) SecretPublisher
	}{
		{name: "success", publisher: func(*testing.T) SecretPublisher { return &fakePublisher{} }},
		{name: "plain error", publisher: func(*testing.T) SecretPublisher {
			return &fakePublisher{publish: func(context.Context) error { return errors.New("cannot write " + testToken) }}
		}},
		{name: "wrapped rotation error", publisher: func(*testing.T) SecretPublisher {
			return &fakePublisher{publish: func(context.Context) error {
				return fmt.Errorf("cannot write %s: %w", testToken,
					newRotationError(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_THROTTLED, ""))
			}}
		}},
		{name: "AWS error", publisher: func(t *testing.T) SecretPublisher { return newTestAWSPublisher(t, awsFailure) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rt := newRotateTest(t)
			rt.handler.publisher = tc.publisher(t)
			_, err := rt.run(rt.task())
			require.NoError(t, err)

			state, err := protojson.Marshal(rt.state())
			require.NoError(t, err)
			info, err := protojson.Marshal(rt.describe())
			require.NoError(t, err)
			output := string(state) + string(info)
			for _, entry := range rt.logs.All() {
				output += fmt.Sprintf("%s %+v\n", entry.Message, entry.ContextMap())
			}
			for name, recordings := range rt.metrics.Snapshot() {
				for _, recording := range recordings {
					output += fmt.Sprintf("%s %v\n", name, recording.Tags)
				}
			}
			require.NotContains(t, output, testToken)
		})
	}
}
