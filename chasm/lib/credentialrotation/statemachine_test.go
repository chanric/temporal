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
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	testNamespaceID = "namespace-id"
	testNamespace   = "test-namespace"
	testSecretARN   = "arn:aws:secretsmanager:us-west-2:123456789012:secret:worker-key-AbCdEf"
	testInterval    = 60 * time.Minute
	testOverlap     = 20 * time.Minute
)

var testStart = time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)

// rotationTest drives one rotation through a test engine with a controlled clock.
type rotationTest struct {
	*testing.T
	ctx        context.Context
	engine     *chasmtest.Engine
	timeSource *clock.EventTimeSource
	ref        chasm.ComponentRef
}

func testSettings() *credentialrotationspb.CredentialRotationSettings {
	return &credentialrotationspb.CredentialRotationSettings{
		SecretArn:   testSecretARN,
		RotateEvery: durationpb.New(testInterval),
		KeyLifetime: durationpb.New(testInterval + testOverlap),
		RoleArn:     "arn:aws:iam::123456789012:role/rotation",
		ExternalId:  "external-id",
		Subject:     "worker-key",
	}
}

func testConfig() *Config {
	return configProvider(dynamicconfig.NewNoopCollection())
}

func newRotationTest(t *testing.T) *rotationTest {
	return newRotationTestWithLibrary(t, newLibrary(testConfig(), nil, &rotateTaskHandler{}))
}

func newRotationTestWithLibrary(t *testing.T, library *Library, opts ...chasmtest.EngineOption) *rotationTest {
	t.Helper()
	registry := chasm.NewRegistry(log.NewNoopLogger())
	require.NoError(t, registry.Register(&chasm.CoreLibrary{}))
	require.NoError(t, registry.Register(library))
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(testStart)
	opts = append(opts, chasmtest.WithTimeSource(timeSource), chasmtest.WithNamespaceName(testNamespaceID, testNamespace))
	engine := chasmtest.NewEngine(t, registry, opts...)
	rt := &rotationTest{
		T:          t,
		ctx:        chasm.NewEngineContext(t.Context(), engine),
		engine:     engine,
		timeSource: timeSource,
	}
	rt.create()
	return rt
}

// create starts a rotation and points ref at it.
func (rt *rotationTest) create() {
	rt.Helper()
	result, err := chasm.StartExecution(
		rt.ctx,
		chasm.ExecutionKey{NamespaceID: testNamespaceID, BusinessID: testSecretARN},
		func(ctx chasm.MutableContext, settings *credentialrotationspb.CredentialRotationSettings) (*Rotation, error) {
			return newRotation(ctx, settings)
		},
		testSettings(),
	)
	require.NoError(rt, err)
	rt.ref = chasm.NewComponentRef[*Rotation](result.ExecutionKey)
}

func (rt *rotationTest) describe() *credentialrotationspb.CredentialRotationInfo {
	rt.Helper()
	info, err := chasm.ReadComponent(rt.ctx, rt.ref, (*Rotation).describe, nil)
	require.NoError(rt, err)
	return info
}

func (rt *rotationTest) state() *credentialrotationpb.RotationState {
	rt.Helper()
	state, err := chasm.ReadComponent(rt.ctx, rt.ref, func(r *Rotation, _ chasm.Context, _ chasm.NoValue) (*credentialrotationpb.RotationState, error) {
		return common.CloneProto(r.RotationState), nil
	}, nil)
	require.NoError(rt, err)
	return state
}

type rotationUpdate = func(*Rotation, chasm.MutableContext, chasm.NoValue) (*credentialrotationspb.CredentialRotationInfo, error)

func (rt *rotationTest) tryUpdate(update rotationUpdate) (*credentialrotationspb.CredentialRotationInfo, error) {
	info, _, err := chasm.UpdateComponent(rt.ctx, rt.ref, update, nil)
	return info, err
}

func (rt *rotationTest) update(update rotationUpdate) *credentialrotationspb.CredentialRotationInfo {
	rt.Helper()
	info, err := rt.tryUpdate(update)
	require.NoError(rt, err)
	return info
}

func (rt *rotationTest) requireRejected(update rotationUpdate) {
	rt.Helper()
	before := rt.state()
	_, err := rt.tryUpdate(update)
	require.ErrorAs(rt, err, new(*serviceerror.FailedPrecondition))
	protorequire.ProtoEqual(rt, before, rt.state())
}

func (rt *rotationTest) record(result attemptResult) {
	rt.Helper()
	_, _, err := chasm.UpdateComponent(rt.ctx, rt.ref, (*Rotation).recordAttempt, result)
	require.NoError(rt, err)
}

// publish records success for the running attempt.
func (rt *rotationTest) publish() {
	rt.Helper()
	state := rt.state()
	rt.record(attemptResult{keyID: state.GetPendingKeyId(), attempt: state.GetAttempt()})
}

// fail records a failure for the running attempt.
func (rt *rotationTest) fail(failureType credentialrotationspb.CredentialRotationFailureType) {
	rt.Helper()
	state := rt.state()
	rt.record(attemptResult{
		keyID:   state.GetPendingKeyId(),
		attempt: state.GetAttempt(),
		failure: &credentialrotationspb.CredentialRotationFailure{Type: failureType, Message: "failed"},
	})
}

// moveTo sets the clock to an offset from the start and fires every timer that is due.
func (rt *rotationTest) moveTo(offset time.Duration) {
	rt.Helper()
	rt.timeSource.Update(testStart.Add(offset))
	for {
		executed, err := rt.engine.FirePureTasks(rt.ref, rt.timeSource.Now())
		require.NoError(rt, err)
		if executed == 0 {
			return
		}
	}
}

func (rt *rotationTest) requireState(expected credentialrotationspb.CredentialRotationState) {
	rt.Helper()
	require.Equal(rt, expected, rt.state().GetState())
}

func (rt *rotationTest) outboundTasks() []tasks.Task {
	rt.Helper()
	byCategory, err := rt.engine.Tasks(rt.ref)
	require.NoError(rt, err)
	return byCategory[tasks.CategoryOutbound]
}

func at(offset time.Duration) *timestamppb.Timestamp {
	return timestamppb.New(testStart.Add(offset))
}

func TestCreateStartsRotating(t *testing.T) {
	t.Parallel()
	rt := newRotationTest(t)
	state := rt.state()
	require.NotEmpty(t, state.GetPendingKeyId())
	protorequire.ProtoEqual(t, &credentialrotationpb.RotationState{
		Settings: testSettings(),
		State:    credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING,
		Keys: []*credentialrotationspb.CredentialRotationKey{{
			KeyId:          state.GetPendingKeyId(),
			IssueTime:      at(0),
			ExpirationTime: at(80 * time.Minute),
			State:          credentialrotationspb.CredentialRotationKey_STATE_PENDING,
		}},
		PendingKeyId: state.GetPendingKeyId(),
		Attempt:      1,
		CreateTime:   at(0),
	}, state)

	outbound := rt.outboundTasks()
	require.Len(t, outbound, 1)
	task, ok := outbound[0].(*tasks.ChasmTask)
	require.True(t, ok)
	require.Equal(t, testSecretARN, task.Destination)
}

func TestIssueTimeIsWholeSecond(t *testing.T) {
	t.Parallel()
	rt := newRotationTest(t)
	rt.publish()
	rt.moveTo(60*time.Minute + 700*time.Millisecond)
	key := rt.state().GetKeys()[1]
	protorequire.ProtoEqual(t, at(60*time.Minute), key.GetIssueTime())
}

func TestPublishedSchedulesNext(t *testing.T) {
	t.Parallel()
	rt := newRotationTest(t)
	keyID := rt.state().GetPendingKeyId()
	rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED)
	rt.moveTo(time.Minute)
	rt.publish()
	protorequire.ProtoEqual(t, &credentialrotationpb.RotationState{
		Settings: testSettings(),
		State:    credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED,
		Keys: []*credentialrotationspb.CredentialRotationKey{{
			KeyId:          keyID,
			IssueTime:      at(0),
			ExpirationTime: at(80 * time.Minute),
			PublishTime:    at(time.Minute),
			State:          credentialrotationspb.CredentialRotationKey_STATE_PUBLISHED,
		}},
		CurrentKeyId:     keyID,
		CreateTime:       at(0),
		NextRotationTime: at(60 * time.Minute),
	}, rt.state())
}

func TestDueCreatesOverlappingKey(t *testing.T) {
	t.Parallel()
	rt := newRotationTest(t)
	rt.publish()
	first := rt.state().GetCurrentKeyId()

	rt.moveTo(59*time.Minute + 59*time.Second)
	rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED)

	rt.moveTo(60 * time.Minute)
	rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING)
	rt.publish()
	info := rt.describe()
	require.Len(t, info.GetKeys(), 2)
	require.Equal(t, first, info.GetKeys()[0].GetKeyId())
	require.Equal(t, info.GetCurrentKeyId(), info.GetKeys()[1].GetKeyId())
	protorequire.ProtoEqual(t, at(140*time.Minute), info.GetKeys()[1].GetExpirationTime())
	protorequire.ProtoEqual(t, at(140*time.Minute), info.GetLatestExpirationTime())

	rt.moveTo(81 * time.Minute)
	info = rt.describe()
	require.Len(t, info.GetKeys(), 1)
	require.NotEqual(t, first, info.GetKeys()[0].GetKeyId())
}

func TestFailureBacksOffAndRetries(t *testing.T) {
	t.Parallel()
	rt := newRotationTest(t)
	keyID := rt.state().GetPendingKeyId()
	rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED)

	state := rt.state()
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF, state.GetState())
	protorequire.ProtoEqual(t, &credentialrotationspb.CredentialRotationFailure{
		Type:        credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED,
		Message:     "failed",
		FailureTime: at(0),
	}, state.GetLastFailure())
	require.True(t, state.GetNextAttemptTime().AsTime().After(testStart))

	rt.moveTo(time.Minute)
	state = rt.state()
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, state.GetState())
	require.Equal(t, int32(2), state.GetAttempt())
	require.Equal(t, keyID, state.GetPendingKeyId())
	require.Nil(t, state.GetNextAttemptTime())
	require.Len(t, rt.outboundTasks(), 2)
}

func TestRetryDelay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		maxInterval time.Duration
		overlap     time.Duration
		cap         time.Duration
	}{
		{name: "limited by overlap", maxInterval: 5 * time.Minute, overlap: 20 * time.Minute, cap: 2 * time.Minute},
		{name: "limited by config", maxInterval: 10 * time.Second, overlap: 20 * time.Minute, cap: 10 * time.Second},
		{name: "cap below first delay", maxInterval: 5 * time.Minute, overlap: 5 * time.Second, cap: 500 * time.Millisecond},
		{name: "one second overlap", maxInterval: 5 * time.Minute, overlap: time.Second, cap: 100 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, attempt := range []int32{1, 5, 50, 5000} {
				delay := retryDelay(attempt, tc.maxInterval, tc.overlap)
				require.Positive(t, delay)
				require.LessOrEqual(t, delay, tc.cap)
			}
			// Late attempts wait close to the cap rather than the first delay.
			require.GreaterOrEqual(t, retryDelay(50, tc.maxInterval, tc.overlap), tc.cap/2)
		})
	}
}

func TestPendingKeyReplaced(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// run leaves the second key pending until its interval ends.
		run func(rt *rotationTest)
	}{
		{name: "attempt never ran", run: func(*rotationTest) {}},
		{name: "attempts kept failing", run: func(rt *rotationTest) {
			rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rt := newRotationTest(t)
			oldKeyID := rt.state().GetPendingKeyId()
			rt.timeSource.Update(testStart.Add(60*time.Minute - 10*time.Millisecond))
			tc.run(rt)

			rt.timeSource.Update(testStart.Add(60 * time.Minute))
			_, err := rt.engine.FirePureTasks(rt.ref, rt.timeSource.Now())
			require.NoError(t, err)
			state := rt.state()
			require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, state.GetState())
			require.Equal(t, int32(1), state.GetAttempt())
			require.Nil(t, state.GetNextAttemptTime())
			require.Len(t, state.GetKeys(), 2)
			require.Equal(t, oldKeyID, state.GetKeys()[0].GetKeyId())
			require.Equal(t, credentialrotationspb.CredentialRotationKey_STATE_UNCONFIRMED, state.GetKeys()[0].GetState())
			require.NotEqual(t, oldKeyID, state.GetPendingKeyId())
			protorequire.ProtoEqual(t, &credentialrotationspb.CredentialRotationKey{
				KeyId:          state.GetPendingKeyId(),
				IssueTime:      at(60 * time.Minute),
				ExpirationTime: at(140 * time.Minute),
				State:          credentialrotationspb.CredentialRotationKey_STATE_PENDING,
			}, state.GetKeys()[1])
		})
	}
}

func TestConflictReplacesKeyAtOnce(t *testing.T) {
	t.Parallel()
	rt := newRotationTest(t)
	oldKeyID := rt.state().GetPendingKeyId()
	rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT)
	state := rt.state()
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, state.GetState())
	require.NotEqual(t, oldKeyID, state.GetPendingKeyId())
	require.Equal(t, int32(1), state.GetAttempt())
	require.Len(t, rt.outboundTasks(), 2)
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT, state.GetLastFailure().GetType())
}

func TestStaleResultIgnored(t *testing.T) {
	t.Parallel()
	rt := newRotationTest(t)
	keyID := rt.state().GetPendingKeyId()
	rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_TIMEOUT)
	rt.moveTo(time.Minute)

	// A result from the first attempt arrives after the second one started.
	before := rt.state()
	rt.record(attemptResult{keyID: keyID, attempt: 1})
	protorequire.ProtoEqual(t, before, rt.state())

	// A result for a replaced key arrives after its replacement started.
	rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT)
	before = rt.state()
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, before.GetState())
	rt.record(attemptResult{keyID: keyID, attempt: 1})
	protorequire.ProtoEqual(t, before, rt.state())
}

func TestCanAttempt(t *testing.T) {
	t.Parallel()
	rt := newRotationTest(t)
	state := rt.state()
	rotation := &Rotation{RotationState: state}
	keyID := state.GetPendingKeyId()
	require.True(t, rotation.canAttempt(testStart, keyID, 1))
	require.True(t, rotation.canAttempt(testStart.Add(testInterval-time.Second), keyID, 1))
	require.False(t, rotation.canAttempt(testStart.Add(testInterval), keyID, 1))
	require.False(t, rotation.canAttempt(testStart, keyID, 2))
	require.False(t, rotation.canAttempt(testStart, "other-key", 1))
	state.State = credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF
	require.False(t, rotation.canAttempt(testStart, keyID, 1))
}

func TestRotateNow(t *testing.T) {
	t.Parallel()
	t.Run("scheduled", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.publish()
		rt.moveTo(10 * time.Minute)
		rt.update((*Rotation).rotateNow)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING)
		rt.publish()
		protorequire.ProtoEqual(t, at(70*time.Minute), rt.state().GetNextRotationTime())

		// The timer of the replaced schedule does nothing.
		rt.moveTo(60 * time.Minute)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED)
		rt.moveTo(70 * time.Minute)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING)
	})
	t.Run("paused", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.publish()
		rt.update((*Rotation).pause)
		rt.update((*Rotation).rotateNow)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING)
		require.True(t, rt.state().GetPaused())
	})
	t.Run("backing off", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		keyID := rt.state().GetPendingKeyId()
		rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED)
		rt.update((*Rotation).rotateNow)
		state := rt.state()
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, state.GetState())
		require.Equal(t, keyID, state.GetPendingKeyId())
		require.Equal(t, int32(2), state.GetAttempt())

		// The retry timer of the earlier failure does not start another attempt.
		rt.moveTo(time.Minute)
		require.Equal(t, int32(2), rt.state().GetAttempt())
	})
	t.Run("rotating", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.requireRejected((*Rotation).rotateNow)
	})
	t.Run("deleted", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.update((*Rotation).requestDelete)
		rt.requireRejected((*Rotation).rotateNow)
	})
}

func TestRotateNowKeyCap(t *testing.T) {
	t.Parallel()
	rt := newRotationTest(t)
	rt.publish()
	for range 4 {
		rt.update((*Rotation).rotateNow)
		rt.publish()
	}
	require.Len(t, rt.state().GetKeys(), 5)
	rt.requireRejected((*Rotation).rotateNow)

	rt.moveTo(60 * time.Minute)
	rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING)
	require.Len(t, rt.state().GetKeys(), 6)
	rt.publish()

	// The first five keys have expired, so the cap no longer applies.
	rt.moveTo(81 * time.Minute)
	rt.update((*Rotation).rotateNow)
	require.Len(t, rt.state().GetKeys(), 2)
}

func TestPause(t *testing.T) {
	t.Parallel()
	t.Run("stops a scheduled rotation", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.publish()
		info := rt.update((*Rotation).pause)
		require.True(t, info.GetPaused())
		rt.moveTo(3 * time.Hour)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED)
	})
	t.Run("lets a rotation in progress finish", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.update((*Rotation).pause)
		rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_THROTTLED)
		rt.moveTo(time.Minute)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING)
		rt.publish()
		rt.moveTo(3 * time.Hour)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED)
	})
	t.Run("rejected after delete", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.update((*Rotation).requestDelete)
		rt.requireRejected((*Rotation).pause)
		rt.requireRejected((*Rotation).unpause)
	})
}

func TestUnpause(t *testing.T) {
	t.Parallel()
	t.Run("overdue", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.publish()
		rt.update((*Rotation).pause)
		rt.moveTo(65 * time.Minute)
		info := rt.update((*Rotation).unpause)
		require.False(t, info.GetPaused())
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING, info.GetState())
	})
	t.Run("before due", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.publish()
		rt.update((*Rotation).pause)
		rt.moveTo(30 * time.Minute)
		rt.update((*Rotation).unpause)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED)
		rt.moveTo(59 * time.Minute)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED)
		rt.moveTo(60 * time.Minute)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING)
	})
	t.Run("not paused", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.publish()
		before := rt.state()
		rt.update((*Rotation).unpause)
		protorequire.ProtoEqual(t, before, rt.state())
	})
}

func TestDelete(t *testing.T) {
	t.Parallel()
	t.Run("scheduled", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.publish()
		info := rt.update((*Rotation).requestDelete)
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED, info.GetState())
		protorequire.ProtoEqual(t, at(80*time.Minute), info.GetLatestExpirationTime())
	})
	t.Run("backing off", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED)
		rt.update((*Rotation).requestDelete)
		rt.requireState(credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED)
	})
	t.Run("rotating", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		state := rt.state()
		info := rt.update((*Rotation).requestDelete)
		require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED, info.GetState())
		protorequire.ProtoEqual(t, at(80*time.Minute), info.GetLatestExpirationTime())

		deleted := rt.state()
		rt.record(attemptResult{keyID: state.GetPendingKeyId(), attempt: 1})
		protorequire.ProtoEqual(t, deleted, rt.state())
		rt.update((*Rotation).requestDelete)
		protorequire.ProtoEqual(t, deleted, rt.state())
	})
}

func TestExpiryRisk(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		start     func(rt *rotationTest)
		threshold time.Duration
	}{
		{name: "no first key", start: func(*rotationTest) {}, threshold: 10 * time.Minute},
		{name: "next rotation never ran", start: func(rt *rotationTest) { rt.publish() }, threshold: 70 * time.Minute},
		{name: "next rotation keeps failing", start: func(rt *rotationTest) {
			rt.publish()
			rt.moveTo(60 * time.Minute)
			rt.fail(credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED)
		}, threshold: 70 * time.Minute},
		{name: "paused", start: func(rt *rotationTest) {
			rt.publish()
			rt.update((*Rotation).pause)
		}, threshold: 70 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rt := newRotationTest(t)
			tc.start(rt)
			rt.timeSource.Update(testStart.Add(tc.threshold - time.Second))
			require.False(t, rt.describe().GetExpiryRisk())
			rt.timeSource.Update(testStart.Add(tc.threshold + time.Second))
			require.True(t, rt.describe().GetExpiryRisk())
		})
	}
	t.Run("deleted", func(t *testing.T) {
		t.Parallel()
		rt := newRotationTest(t)
		rt.publish()
		rt.update((*Rotation).requestDelete)
		rt.timeSource.Update(testStart.Add(75 * time.Minute))
		require.False(t, rt.describe().GetExpiryRisk())
	})
}
