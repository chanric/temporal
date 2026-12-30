package credentialrotation

import (
	"context"
	"errors"
	"time"

	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/chasm"
	credentialrotationpb "go.temporal.io/server/chasm/lib/credentialrotation/gen/credentialrotationpb/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/testhooks"
	"go.uber.org/fx"
)

// attemptTimeout limits issuing and publishing a key. It leaves time to save the result before the outbound queue's
// own limit.
const attemptTimeout = 8 * time.Second

var errAttemptEnded = errors.New("attempt has ended")

type (
	// rotateTaskHandler issues the pending key and writes it to the secret.
	rotateTaskHandler struct {
		chasm.SideEffectTaskHandlerBase[*credentialrotationpb.RotateTask]

		issuer         KeyIssuer
		verifier       *keyVerifier
		publisher      SecretPublisher
		metricsHandler metrics.Handler
		logger         log.Logger
		testHooks      testhooks.TestHooks
		attemptTimeout time.Duration
	}

	rotateTaskHandlerOptions struct {
		fx.In

		KeyIssuer       KeyIssuer
		SecretPublisher SecretPublisher
		ClaimMapper     authorization.ClaimMapper
		Authorizer      authorization.Authorizer
		AudienceMapper  authorization.JWTAudienceMapper `optional:"true"`
		MetricsHandler  metrics.Handler
		Logger          log.Logger
		TestHooks       testhooks.TestHooks
	}

	// attemptInput is what an attempt needs from the rotation.
	attemptInput struct {
		canAttempt bool
		issue      IssueKeyRequest
		publish    PublishSecretRequest
	}
)

func newRotateTaskHandler(options rotateTaskHandlerOptions) *rotateTaskHandler {
	return &rotateTaskHandler{
		issuer: options.KeyIssuer,
		verifier: &keyVerifier{
			claimMapper:    options.ClaimMapper,
			authorizer:     options.Authorizer,
			audienceMapper: options.AudienceMapper,
		},
		publisher:      options.SecretPublisher,
		metricsHandler: options.MetricsHandler,
		logger:         options.Logger,
		testHooks:      options.TestHooks,
		attemptTimeout: attemptTimeout,
	}
}

func (h *rotateTaskHandler) Validate(
	ctx chasm.Context,
	r *Rotation,
	_ chasm.TaskInvocation,
	task *credentialrotationpb.RotateTask,
) (bool, error) {
	return r.canAttempt(ctx.Now(r), task.GetKeyId(), task.GetAttempt()), nil
}

// Execute makes one attempt. It returns nil after saving a failed attempt, because the rotation schedules its own
// retries.
func (h *rotateTaskHandler) Execute(
	ctx context.Context,
	ref chasm.ComponentRef,
	_ chasm.TaskAttributes,
	task *credentialrotationpb.RotateTask,
) error {
	input, err := chasm.ReadComponent(ctx, ref, (*Rotation).loadAttemptInput, task)
	if err != nil {
		return err
	}
	if !input.canAttempt {
		return nil
	}

	failure := h.attempt(ctx, namespace.ID(ref.NamespaceID), input, func(ctx context.Context) error {
		return confirmAttempt(ctx, ref.ExecutionKey, task)
	})
	recorded, _, err := chasm.UpdateComponent(ctx, ref, (*Rotation).recordAttempt, attemptResult{
		keyID:   task.GetKeyId(),
		attempt: task.GetAttempt(),
		failure: failure,
	})
	if err != nil {
		return err
	}
	if recorded {
		h.report(input, failure)
	}
	return nil
}

// confirmAttempt returns an error if the attempt may not write the secret anymore.
func confirmAttempt(ctx context.Context, key chasm.ExecutionKey, task *credentialrotationpb.RotateTask) error {
	// Without a run ID, the read finds the rotation that replaced a deleted one.
	key.RunID = ""
	input, err := chasm.ReadComponent(ctx, chasm.NewComponentRef[*Rotation](key), (*Rotation).loadAttemptInput, task)
	if err != nil {
		return err
	}
	if !input.canAttempt {
		return errAttemptEnded
	}
	return nil
}

// attempt issues, verifies and publishes the key. It returns nil if the key was published.
func (h *rotateTaskHandler) attempt(
	ctx context.Context,
	namespaceID namespace.ID,
	input attemptInput,
	confirm func(context.Context) error,
) *credentialrotationspb.CredentialRotationFailure {
	ctx, cancel := context.WithTimeout(ctx, h.attemptTimeout)
	defer cancel()

	token, err := h.issuer.IssueKey(ctx, input.issue)
	if err != nil {
		return failureFromError(ctx, err)
	}
	if err := h.verifier.verifyKey(ctx, input.issue.Namespace, token); err != nil {
		return failureFromError(ctx, err)
	}
	request := input.publish
	request.Token = token
	if hook, ok := testhooks.Get(h.testHooks, testhooks.CredentialRotationPublishSecret, namespaceID); ok {
		if err = confirm(ctx); err == nil {
			err = hook(ctx, request.SecretARN, request.RequestToken, request.Token.Reveal())
		}
	} else {
		err = h.publisher.PublishSecret(ctx, request, confirm)
	}
	if err != nil {
		return failureFromError(ctx, err)
	}
	return nil
}

// report records metrics and logs for a saved attempt.
func (h *rotateTaskHandler) report(input attemptInput, failure *credentialrotationspb.CredentialRotationFailure) {
	namespaceTag := metrics.NamespaceTag(input.issue.Namespace)
	if failure == nil {
		publishedCounter.With(h.metricsHandler).Record(1, namespaceTag)
		return
	}
	failureCounter.With(h.metricsHandler).Record(1, namespaceTag, failureTypeTag(failure.GetType()))
	if failure.GetType() == credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT {
		pendingKeyReplacedCounter.With(h.metricsHandler).Record(1, namespaceTag)
	}
	h.logger.Warn("Credential rotation attempt failed",
		tag.WorkflowNamespace(input.issue.Namespace),
		tag.NewStringTag("secret-arn", input.publish.SecretARN),
		tag.NewStringTag("key-id", input.issue.KeyID),
		tag.NewStringTag("failure-type", failure.GetType().String()),
		tag.NewStringTag("failure-code", failure.GetCode()),
	)
}

// retryTaskHandler starts the next attempt when the backoff ends.
type retryTaskHandler struct {
	chasm.PureTaskHandlerBase
}

func (h *retryTaskHandler) Validate(
	_ chasm.Context,
	r *Rotation,
	_ chasm.TaskInvocation,
	task *credentialrotationpb.RetryTask,
) (bool, error) {
	return r.GetState() == credentialrotationspb.CREDENTIAL_ROTATION_STATE_BACKING_OFF &&
		r.GetPendingKeyId() == task.GetKeyId() &&
		r.GetAttempt() == task.GetAttempt(), nil
}

func (h *retryTaskHandler) Execute(
	ctx chasm.MutableContext,
	r *Rotation,
	_ chasm.TaskAttributes,
	_ *credentialrotationpb.RetryTask,
) error {
	return transitionRetried.Apply(r, ctx, eventRetried{})
}

// rotationDueTaskHandler starts a scheduled rotation.
type rotationDueTaskHandler struct {
	chasm.PureTaskHandlerBase
}

func (h *rotationDueTaskHandler) Validate(
	_ chasm.Context,
	r *Rotation,
	_ chasm.TaskInvocation,
	task *credentialrotationpb.RotationDueTask,
) (bool, error) {
	return r.GetState() == credentialrotationspb.CREDENTIAL_ROTATION_STATE_SCHEDULED &&
		!r.GetPaused() &&
		r.GetNextRotationTime().AsTime().Equal(task.GetRotationTime().AsTime()), nil
}

func (h *rotationDueTaskHandler) Execute(
	ctx chasm.MutableContext,
	r *Rotation,
	_ chasm.TaskAttributes,
	_ *credentialrotationpb.RotationDueTask,
) error {
	return transitionRotationStarted.Apply(r, ctx, eventRotationStarted{})
}

// replacePendingKeyTaskHandler replaces a pending key that was not published within one interval.
type replacePendingKeyTaskHandler struct {
	chasm.PureTaskHandlerBase
}

func (h *replacePendingKeyTaskHandler) Validate(
	_ chasm.Context,
	r *Rotation,
	_ chasm.TaskInvocation,
	task *credentialrotationpb.ReplacePendingKeyTask,
) (bool, error) {
	return transitionPendingKeyReplaced.Possible(r) && r.GetPendingKeyId() == task.GetKeyId(), nil
}

func (h *replacePendingKeyTaskHandler) Execute(
	ctx chasm.MutableContext,
	r *Rotation,
	_ chasm.TaskAttributes,
	_ *credentialrotationpb.ReplacePendingKeyTask,
) error {
	if err := transitionPendingKeyReplaced.Apply(r, ctx, eventPendingKeyReplaced{}); err != nil {
		return err
	}
	pendingKeyReplacedCounter.With(ctx.MetricsHandler()).Record(1)
	return nil
}
