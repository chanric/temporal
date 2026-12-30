package credentialrotation

import (
	"time"

	"github.com/google/uuid"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/chasm"
	credentialrotationpb "go.temporal.io/server/chasm/lib/credentialrotation/gen/credentialrotationpb/v1"
	"go.temporal.io/server/common/backoff"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const retryInitialInterval = time.Second

type eventRotationStarted struct{}

// transitionRotationStarted reserves a new key and starts the first attempt to publish it.
var transitionRotationStarted = chasm.NewTransition(
	[]credentialrotationspb.CredentialRotationState{
		credentialrotationspb.CREDENTIAL_ROTATION_STATE_UNSPECIFIED,
		credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED,
	},
	credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING,
	func(r *Rotation, ctx chasm.MutableContext, _ eventRotationStarted) error {
		r.stagePendingKey(ctx)
		r.startRotationAttempt(ctx)
		return nil
	},
)

type eventRetried struct{}

// transitionRetried starts the next attempt to publish the pending key.
var transitionRetried = chasm.NewTransition(
	[]credentialrotationspb.CredentialRotationState{credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF},
	credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING,
	func(r *Rotation, ctx chasm.MutableContext, _ eventRetried) error {
		r.startRotationAttempt(ctx)
		return nil
	},
)

type eventPublished struct{}

// transitionPublished makes the pending key current and schedules the next rotation.
var transitionPublished = chasm.NewTransition(
	[]credentialrotationspb.CredentialRotationState{credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING},
	credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED,
	func(r *Rotation, ctx chasm.MutableContext, _ eventPublished) error {
		key := r.key(r.GetPendingKeyId())
		key.State = credentialrotationspb.CredentialRotationKey_STATE_PUBLISHED
		key.PublishTime = timestamppb.New(ctx.Now(r))
		r.CurrentKeyId = key.GetKeyId()
		r.PendingKeyId = ""
		r.Attempt = 0
		r.LastFailure = nil
		r.NextRotationTime = timestamppb.New(r.rotationDueTime(key))
		r.scheduleNextRotation(ctx)
		return nil
	},
)

type eventAttemptFailed struct {
	failure          *credentialrotationspb.CredentialRotationFailure
	retryMaxInterval time.Duration
}

// transitionAttemptFailed schedules a retry of the pending key.
var transitionAttemptFailed = chasm.NewTransition(
	[]credentialrotationspb.CredentialRotationState{credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING},
	credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF,
	func(r *Rotation, ctx chasm.MutableContext, event eventAttemptFailed) error {
		r.setLastFailure(ctx, event.failure)
		delay := retryDelay(r.GetAttempt(), event.retryMaxInterval, r.overlap())
		r.scheduleRotationAttempt(ctx, ctx.Now(r).Add(delay))
		return nil
	},
)

type eventPendingKeyReplaced struct {
	// failure is nil when the key was replaced because of its age.
	failure *credentialrotationspb.CredentialRotationFailure
}

// transitionPendingKeyReplaced reserves a new key in place of the pending one and starts the first attempt to publish it.
var transitionPendingKeyReplaced = chasm.NewTransition(
	[]credentialrotationspb.CredentialRotationState{
		credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING,
		credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF,
	},
	credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING,
	func(r *Rotation, ctx chasm.MutableContext, event eventPendingKeyReplaced) error {
		if event.failure != nil {
			r.setLastFailure(ctx, event.failure)
		}
		r.key(r.GetPendingKeyId()).State = credentialrotationspb.CredentialRotationKey_STATE_UNCONFIRMED
		r.stagePendingKey(ctx)
		r.startRotationAttempt(ctx)
		return nil
	},
)

type eventDeleted struct{}

// transitionDeleted closes the rotation.
var transitionDeleted = chasm.NewTransition(
	[]credentialrotationspb.CredentialRotationState{
		credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING,
		credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF,
		credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED,
	},
	credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED,
	func(r *Rotation, _ chasm.MutableContext, _ eventDeleted) error {
		r.NextAttemptTime = nil
		r.NextRotationTime = nil
		return nil
	},
)

// stagePendingKey records a new pending key and schedules its replacement.
func (r *Rotation) stagePendingKey(ctx chasm.MutableContext) {
	now := ctx.Now(r)
	keyID, issueTime := uuid.NewString(), now.Truncate(time.Second)
	r.Keys = append(r.unexpiredKeys(now), &credentialrotationspb.CredentialRotationKey{
		KeyId:          keyID,
		IssueTime:      timestamppb.New(issueTime),
		ExpirationTime: timestamppb.New(issueTime.Add(r.keyLifetime())),
		State:          credentialrotationspb.CredentialRotationKey_STATE_PENDING,
	})
	r.PendingKeyId = keyID
	r.Attempt = 0
	r.NextRotationTime = nil
	ctx.AddTask(
		r,
		chasm.TaskAttributes{ScheduledTime: issueTime.Add(r.interval())},
		&credentialrotationpb.ReplacePendingKeyTask{KeyId: keyID},
	)
}

// startRotationAttempt adds the task that issues and publishes the pending key.
func (r *Rotation) startRotationAttempt(ctx chasm.MutableContext) {
	r.Attempt++
	r.NextAttemptTime = nil
	ctx.AddTask(
		r,
		chasm.TaskAttributes{Destination: r.GetSettings().GetSecretArn()},
		&credentialrotationpb.RotateTask{KeyId: r.GetPendingKeyId(), Attempt: r.GetAttempt()},
	)
}

// scheduleRotationAttempt adds the timer that starts the next attempt.
func (r *Rotation) scheduleRotationAttempt(ctx chasm.MutableContext, attemptTime time.Time) {
	r.NextAttemptTime = timestamppb.New(attemptTime)
	ctx.AddTask(
		r,
		chasm.TaskAttributes{ScheduledTime: attemptTime},
		&credentialrotationpb.RetryTask{KeyId: r.GetPendingKeyId(), Attempt: r.GetAttempt()},
	)
}

// scheduleNextRotation schedules the next rotation unless paused.
func (r *Rotation) scheduleNextRotation(ctx chasm.MutableContext) {
	if r.GetPaused() {
		return
	}
	ctx.AddTask(
		r,
		chasm.TaskAttributes{ScheduledTime: r.GetNextRotationTime().AsTime()},
		&credentialrotationpb.RotationDueTask{RotationTime: r.GetNextRotationTime()},
	)
}

func (r *Rotation) setLastFailure(ctx chasm.MutableContext, failure *credentialrotationspb.CredentialRotationFailure) {
	r.LastFailure = &credentialrotationspb.CredentialRotationFailure{
		Type:        failure.GetType(),
		Code:        failure.GetCode(),
		Message:     failure.GetMessage(),
		FailureTime: timestamppb.New(ctx.Now(r)),
	}
}

// retryDelay returns the wait after the given attempt. It is at most maxInterval or one tenth of the overlap.
func retryDelay(attempt int32, maxInterval, overlap time.Duration) time.Duration {
	limit := overlap / 10
	if maxInterval > 0 {
		limit = min(limit, maxInterval)
	}
	// ComputeNextDelay stops retrying when the limit is below the initial interval.
	return backoff.NewExponentialRetryPolicy(min(retryInitialInterval, limit)).
		WithMaximumInterval(limit).
		WithExpirationInterval(backoff.NoInterval).
		ComputeNextDelay(0, int(attempt), nil)
}
