// Package credentialrotation keeps the worker API key in an external secret fresh.
package credentialrotation

import (
	"time"

	"go.temporal.io/api/serviceerror"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/chasm"
	credentialrotationpb "go.temporal.io/server/chasm/lib/credentialrotation/gen/credentialrotationpb/v1"
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	libraryName   = "credentialrotation"
	componentName = "rotation"

	// maxListedKeys limits how many keys may be valid when a key is created on request.
	maxListedKeys = 5
)

var (
	Archetype                     = chasm.FullyQualifiedName(libraryName, componentName)
	_         chasm.RootComponent = (*Rotation)(nil)
)

// Rotation is a CHASM root whose business ID is the ARN of the secret it writes to.
type Rotation struct {
	chasm.UnimplementedComponent
	*credentialrotationpb.RotationState

	// Visibility lets namespace deletion find the rotation.
	Visibility chasm.Field[*chasm.Visibility]
}

// newRotation creates a rotation and starts issuing its first key.
func newRotation(ctx chasm.MutableContext, settings *credentialrotationspb.CredentialRotationSettings) (*Rotation, error) {
	r := &Rotation{
		RotationState: &credentialrotationpb.RotationState{Settings: settings},
		Visibility:    chasm.NewComponentField(ctx, chasm.NewVisibility(ctx)),
	}
	r.CreateTime = timestamppb.New(ctx.Now(r))
	if err := transitionRotationStarted.Apply(r, ctx, eventRotationStarted{}); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Rotation) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	if r.GetState() == credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED {
		return chasm.LifecycleStateCompleted
	}
	return chasm.LifecycleStateRunning
}

func (r *Rotation) ContextMetadata(_ chasm.Context) map[string]string {
	return nil
}

func (r *Rotation) Terminate(
	ctx chasm.MutableContext,
	_ chasm.TerminateComponentRequest,
) (chasm.TerminateComponentResponse, error) {
	return chasm.TerminateComponentResponse{}, transitionDeleted.Apply(r, ctx, eventDeleted{})
}

func (r *Rotation) StateMachineState() credentialrotationspb.CredentialRotationState {
	return r.GetState()
}

func (r *Rotation) SetStateMachineState(state credentialrotationspb.CredentialRotationState) {
	r.State = state
}

// attemptResult is the outcome of one attempt. A nil failure means the key was published.
type attemptResult struct {
	keyID   string
	attempt int32
	failure *credentialrotationspb.CredentialRotationFailure
}

// loadAttemptInput returns what the task's attempt needs, if the attempt may still run.
func (r *Rotation) loadAttemptInput(ctx chasm.Context, task *credentialrotationpb.RotateTask) (attemptInput, error) {
	if !r.canAttempt(ctx.Now(r), task.GetKeyId(), task.GetAttempt()) {
		return attemptInput{}, nil
	}
	key, settings := r.key(task.GetKeyId()), r.GetSettings()
	return attemptInput{
		canAttempt: true,
		issue: IssueKeyRequest{
			KeyID:          key.GetKeyId(),
			Namespace:      ctx.NamespaceEntry().Name().String(),
			Subject:        settings.GetSubject(),
			IssueTime:      key.GetIssueTime().AsTime(),
			RefreshAfter:   r.rotationDueTime(key),
			ExpirationTime: key.GetExpirationTime().AsTime(),
		},
		publish: PublishSecretRequest{
			SecretARN:    settings.GetSecretArn(),
			RoleARN:      settings.GetRoleArn(),
			ExternalID:   settings.GetExternalId(),
			RequestToken: key.GetKeyId(),
		},
	}, nil
}

// recordAttempt applies an outcome if it matches the running publish attempt.
func (r *Rotation) recordAttempt(ctx chasm.MutableContext, result attemptResult) (recorded bool, err error) {
	if !r.isRunning(result.keyID, result.attempt) {
		return false, nil
	}
	switch {
	case result.failure == nil:
		err = transitionPublished.Apply(r, ctx, eventPublished{})
	case result.failure.GetType() == credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT:
		err = transitionPendingKeyReplaced.Apply(r, ctx, eventPendingKeyReplaced{failure: result.failure})
	default:
		err = transitionAttemptFailed.Apply(r, ctx, eventAttemptFailed{
			failure:          result.failure,
			retryMaxInterval: configFromContext(ctx).RetryMaxInterval(),
		})
	}
	return err == nil, err
}

// pause stops scheduled rotations. A rotation in progress continues.
func (r *Rotation) pause(ctx chasm.MutableContext, _ chasm.NoValue) (*credentialrotationspb.CredentialRotationInfo, error) {
	if err := r.requireNotDeleted(); err != nil {
		return nil, err
	}
	r.Paused = true
	return r.describe(ctx, nil)
}

// unpause resumes scheduled rotations and starts one if it is overdue.
func (r *Rotation) unpause(ctx chasm.MutableContext, _ chasm.NoValue) (*credentialrotationspb.CredentialRotationInfo, error) {
	if err := r.requireNotDeleted(); err != nil {
		return nil, err
	}
	if r.GetPaused() {
		r.Paused = false
		if r.GetState() == credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED {
			if err := r.resumeSchedule(ctx); err != nil {
				return nil, err
			}
		}
	}
	return r.describe(ctx, nil)
}

func (r *Rotation) resumeSchedule(ctx chasm.MutableContext) error {
	if r.GetNextRotationTime().AsTime().After(ctx.Now(r)) {
		r.scheduleNextRotation(ctx)
		return nil
	}
	return transitionRotationStarted.Apply(r, ctx, eventRotationStarted{})
}

// rotateNow creates a key without waiting for the schedule, or retries the pending key.
func (r *Rotation) rotateNow(ctx chasm.MutableContext, _ chasm.NoValue) (*credentialrotationspb.CredentialRotationInfo, error) {
	switch r.GetState() {
	case credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED:
		if len(r.unexpiredKeys(ctx.Now(r))) >= maxListedKeys {
			return nil, serviceerror.NewFailedPreconditionf("cannot rotate now: %d keys may still be valid", maxListedKeys)
		}
		if err := transitionRotationStarted.Apply(r, ctx, eventRotationStarted{}); err != nil {
			return nil, err
		}
	case credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF:
		if err := transitionRetried.Apply(r, ctx, eventRetried{}); err != nil {
			return nil, err
		}
	case credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING:
		return nil, serviceerror.NewFailedPrecondition("cannot rotate now: a rotation is already in progress")
	default:
		return nil, r.requireNotDeleted()
	}
	return r.describe(ctx, nil)
}

// requestDelete closes the rotation if it is open. A running attempt may still publish its key.
func (r *Rotation) requestDelete(ctx chasm.MutableContext, _ chasm.NoValue) (*credentialrotationspb.CredentialRotationInfo, error) {
	if r.GetState() != credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED {
		if err := transitionDeleted.Apply(r, ctx, eventDeleted{}); err != nil {
			return nil, err
		}
	}
	return r.describe(ctx, nil)
}

// describe returns a copy of the state for an operator.
func (r *Rotation) describe(ctx chasm.Context, _ chasm.NoValue) (*credentialrotationspb.CredentialRotationInfo, error) {
	now := ctx.Now(r)
	state := common.CloneProto(r.RotationState)
	keys := (&Rotation{RotationState: state}).unexpiredKeys(now)
	var latestExpirationTime *timestamppb.Timestamp
	for _, key := range keys {
		if latestExpirationTime == nil || key.GetExpirationTime().AsTime().After(latestExpirationTime.AsTime()) {
			latestExpirationTime = key.GetExpirationTime()
		}
	}
	return &credentialrotationspb.CredentialRotationInfo{
		Settings:             state.GetSettings(),
		State:                state.GetState(),
		Paused:               state.GetPaused(),
		Keys:                 keys,
		CurrentKeyId:         state.GetCurrentKeyId(),
		Attempt:              state.GetAttempt(),
		CreateTime:           state.GetCreateTime(),
		NextRotationTime:     state.GetNextRotationTime(),
		NextAttemptTime:      state.GetNextAttemptTime(),
		LastFailure:          state.GetLastFailure(),
		ExpiryRisk:           r.isExpiryRisk(now),
		LatestExpirationTime: latestExpirationTime,
	}, nil
}

// isExpiryRisk reports whether half of the overlap has passed without a new key.
func (r *Rotation) isExpiryRisk(now time.Time) bool {
	if r.requireNotDeleted() != nil {
		return false
	}
	dueTime := r.GetCreateTime().AsTime()
	if r.GetCurrentKeyId() != "" {
		current := r.key(r.GetCurrentKeyId())
		if current == nil {
			return true
		}
		dueTime = r.rotationDueTime(current)
	}
	return now.After(dueTime.Add(r.overlap() / 2))
}

// canAttempt reports whether the given attempt is running and its key is less than one interval old.
func (r *Rotation) canAttempt(now time.Time, keyID string, attempt int32) bool {
	return r.isRunning(keyID, attempt) &&
		now.Before(r.rotationDueTime(r.key(keyID)))
}

func (r *Rotation) isRunning(keyID string, attempt int32) bool {
	return r.GetState() == credentialrotationspb.CREDENTIAL_ROTATION_STATE_ROTATING &&
		r.GetPendingKeyId() == keyID &&
		r.GetAttempt() == attempt
}

func (r *Rotation) requireNotDeleted() error {
	if r.GetState() == credentialrotationspb.CREDENTIAL_ROTATION_STATE_DELETED {
		return serviceerror.NewFailedPrecondition("credential rotation is deleted")
	}
	return nil
}

// key returns the listed key with the given ID, or nil.
func (r *Rotation) key(keyID string) *credentialrotationspb.CredentialRotationKey {
	for _, key := range r.GetKeys() {
		if key.GetKeyId() == keyID {
			return key
		}
	}
	return nil
}

func (r *Rotation) unexpiredKeys(now time.Time) []*credentialrotationspb.CredentialRotationKey {
	var keys []*credentialrotationspb.CredentialRotationKey
	for _, key := range r.GetKeys() {
		if key.GetExpirationTime().AsTime().After(now) {
			keys = append(keys, key)
		}
	}
	return keys
}

// rotationDueTime anchors the refresh hint and rotation schedule to the same issue time across retries.
func (r *Rotation) rotationDueTime(key *credentialrotationspb.CredentialRotationKey) time.Time {
	return key.GetIssueTime().AsTime().Add(r.interval())
}

func (r *Rotation) interval() time.Duration {
	return r.GetSettings().GetRotateEvery().AsDuration()
}

func (r *Rotation) keyLifetime() time.Duration {
	return r.GetSettings().GetKeyLifetime().AsDuration()
}

func (r *Rotation) overlap() time.Duration {
	return r.keyLifetime() - r.interval()
}
