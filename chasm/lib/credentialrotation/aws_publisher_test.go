package credentialrotation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/require"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
)

const (
	testToken     = "known-token-value"
	testVersionID = "11111111-2222-3333-4444-555555555555"

	assumeRoleResponse = `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>
<AccessKeyId>ASSUMEDKEY</AccessKeyId><SecretAccessKey>assumed-secret</SecretAccessKey>
<SessionToken>assumed-session</SessionToken><Expiration>2100-01-01T00:00:00Z</Expiration>
</Credentials></AssumeRoleResult></AssumeRoleResponse>`
)

// fakeAWSCall is one request to Secrets Manager.
type fakeAWSCall struct {
	operation string
	header    http.Header
	body      map[string]any
}

// fakeAWS stands in for STS and one secret in Secrets Manager.
type fakeAWS struct {
	// assumeRole and operations replace the default responses.
	assumeRole http.HandlerFunc
	operations map[string]http.HandlerFunc

	mu               sync.Mutex
	assumeRoleForm   url.Values
	calls            []fakeAWSCall
	values           map[string]string
	versionIDByLabel map[string]string
}

func (f *fakeAWS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	operation, ok := strings.CutPrefix(r.Header.Get("X-Amz-Target"), "secretsmanager.")
	if !ok {
		f.serveAssumeRole(w, r)
		return
	}
	call := fakeAWSCall{operation: operation, header: r.Header.Clone()}
	if err := json.NewDecoder(r.Body).Decode(&call.body); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	f.mu.Lock()
	f.calls = append(f.calls, call)
	f.mu.Unlock()
	if handler, ok := f.operations[operation]; ok {
		handler(w, r)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch operation {
	case "DescribeSecret":
		labels := map[string][]string{}
		for versionID := range f.values {
			if versionLabels := f.labels(versionID); len(versionLabels) > 0 {
				labels[versionID] = versionLabels
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"VersionIdsToStages": labels})
	case "PutSecretValue":
		f.putSecretValue(w, r, call.body)
	case "UpdateSecretVersionStage":
		f.updateSecretVersionStage(w, r, call.body)
	default:
		http.Error(w, "unexpected operation "+operation, http.StatusNotImplemented)
	}
}

func (f *fakeAWS) serveAssumeRole(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	f.mu.Lock()
	f.assumeRoleForm = r.PostForm
	f.mu.Unlock()
	if f.assumeRole != nil {
		f.assumeRole(w, r)
		return
	}
	_, _ = fmt.Fprint(w, assumeRoleResponse)
}

func (f *fakeAWS) putSecretValue(w http.ResponseWriter, r *http.Request, body map[string]any) {
	versionID, value := fmt.Sprint(body["ClientRequestToken"]), fmt.Sprint(body["SecretString"])
	existing, exists := f.values[versionID]
	if exists && existing != value {
		jsonError("ResourceExistsException", "")(w, r)
		return
	}
	if !exists {
		if f.values == nil {
			f.values, f.versionIDByLabel = map[string]string{}, map[string]string{}
		}
		if len(f.values) == 0 {
			f.versionIDByLabel[awsCurrentLabel] = versionID
		}
		f.values[versionID] = value
		labels, ok := body["VersionStages"].([]any)
		if !ok {
			labels = []any{awsCurrentLabel}
		}
		for _, label := range labels {
			f.versionIDByLabel[fmt.Sprint(label)] = versionID
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"VersionId": versionID, "VersionStages": f.labels(versionID)})
}

func (f *fakeAWS) updateSecretVersionStage(w http.ResponseWriter, r *http.Request, body map[string]any) {
	label := fmt.Sprint(body["VersionStage"])
	removeFrom, _ := body["RemoveFromVersionId"].(string)
	if f.versionIDByLabel[label] != removeFrom {
		jsonError("InvalidParameterException", "")(w, r)
		return
	}
	f.versionIDByLabel[label] = fmt.Sprint(body["MoveToVersionId"])
	_, _ = fmt.Fprint(w, "{}")
}

func (f *fakeAWS) labels(versionID string) []string {
	var labels []string
	for label, labeledVersionID := range f.versionIDByLabel {
		if labeledVersionID == versionID {
			labels = append(labels, label)
		}
	}
	return labels
}

func (f *fakeAWS) currentVersionID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.versionIDByLabel[awsCurrentLabel]
}

// takeOperations returns the Secrets Manager operations called since the last use.
func (f *fakeAWS) takeOperations() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var operations []string
	for _, call := range f.calls {
		operations = append(operations, call.operation)
	}
	f.calls = nil
	return operations
}

// newFakeAWSWithSecret returns a fake whose secret has a current version.
func newFakeAWSWithSecret() *fakeAWS {
	return &fakeAWS{
		values:           map[string]string{"old-key": "old-token"},
		versionIDByLabel: map[string]string{awsCurrentLabel: "old-key"},
	}
}

func newTestAWSPublisher(t *testing.T, fake *fakeAWS) *awsPublisher {
	t.Helper()
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	return newAWSPublisher(func(_ context.Context, region string) (aws.Config, error) {
		return aws.Config{
			Region:           region,
			Credentials:      credentials.NewStaticCredentialsProvider("SERVERKEY", "server-secret", ""),
			BaseEndpoint:     aws.String(server.URL),
			RetryMaxAttempts: 1,
		}, nil
	})
}

func testPublishRequest() PublishSecretRequest {
	return PublishSecretRequest{
		SecretARN:    testSecretARN,
		RoleARN:      testSettings().GetRoleArn(),
		ExternalID:   testSettings().GetExternalId(),
		RequestToken: testVersionID,
		Token:        NewRedactedToken(testToken),
	}
}

func confirmed(context.Context) error {
	return nil
}

func jsonError(code, message string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = fmt.Fprintf(w, `{"__type":%q,"message":%q}`, code, message)
	}
}

func xmlError(code string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprintf(w, `<ErrorResponse><Error><Code>%s</Code><Message>denied</Message></Error></ErrorResponse>`, code)
	}
}

func waitForCancel(_ http.ResponseWriter, r *http.Request) {
	<-r.Context().Done()
}

func TestPublishSecretRequests(t *testing.T) {
	t.Parallel()
	fake := newFakeAWSWithSecret()
	require.NoError(t, newTestAWSPublisher(t, fake).PublishSecret(t.Context(), testPublishRequest(), confirmed))
	bodies := map[string]map[string]any{}
	for _, call := range fake.calls {
		require.Contains(t, call.header.Get("Authorization"), "/us-west-2/secretsmanager/")
		bodies[call.operation] = call.body
	}
	require.Equal(t, map[string]map[string]any{
		"DescribeSecret": {"SecretId": testSecretARN},
		"PutSecretValue": {
			"ClientRequestToken": testVersionID,
			"SecretId":           testSecretARN,
			"SecretString":       testToken,
			"VersionStages":      []any{"temporal-pending"},
		},
		"UpdateSecretVersionStage": {
			"SecretId":            testSecretARN,
			"VersionStage":        "AWSCURRENT",
			"MoveToVersionId":     testVersionID,
			"RemoveFromVersionId": "old-key",
		},
	}, bodies)
	require.Equal(t, []string{"DescribeSecret", "PutSecretValue", "UpdateSecretVersionStage"}, fake.takeOperations())
	require.Equal(t, testVersionID, fake.currentVersionID())
}

func TestPublishSecretFirstVersion(t *testing.T) {
	t.Parallel()
	fake := &fakeAWS{}
	require.NoError(t, newTestAWSPublisher(t, fake).PublishSecret(t.Context(), testPublishRequest(), confirmed))
	require.Equal(t, []string{"DescribeSecret", "PutSecretValue"}, fake.takeOperations())
	require.Equal(t, testVersionID, fake.currentVersionID())
}

func TestPublishSecretRepeated(t *testing.T) {
	t.Parallel()
	fake := newFakeAWSWithSecret()
	publisher := newTestAWSPublisher(t, fake)
	request := testPublishRequest()
	require.NoError(t, publisher.PublishSecret(t.Context(), request, confirmed))
	fake.takeOperations()
	require.NoError(t, publisher.PublishSecret(t.Context(), request, confirmed))
	require.Equal(t, []string{"DescribeSecret", "PutSecretValue"}, fake.takeOperations())
	require.Equal(t, testVersionID, fake.currentVersionID())

	request.Token = NewRedactedToken("other-token")
	rotationErr, ok := errors.AsType[*rotationError](publisher.PublishSecret(t.Context(), request, confirmed))
	require.True(t, ok)
	require.Equal(t, credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT, rotationErr.failureType)
}

// TestPublishSecretRetriesMove checks that a token written by an attempt that then failed can still become current.
func TestPublishSecretRetriesMove(t *testing.T) {
	t.Parallel()
	fake := newFakeAWSWithSecret()
	fake.operations = map[string]http.HandlerFunc{"UpdateSecretVersionStage": jsonError("InternalServiceError", "")}
	publisher := newTestAWSPublisher(t, fake)
	require.Error(t, publisher.PublishSecret(t.Context(), testPublishRequest(), confirmed))
	require.Equal(t, "old-key", fake.currentVersionID())

	fake.operations = nil
	require.NoError(t, publisher.PublishSecret(t.Context(), testPublishRequest(), confirmed))
	require.Equal(t, testVersionID, fake.currentVersionID())
}

func TestPublishSecretKeepsNewerVersion(t *testing.T) {
	t.Parallel()
	for name, fake := range map[string]*fakeAWS{
		"empty secret":    {},
		"existing secret": newFakeAWSWithSecret(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			publisher := newTestAWSPublisher(t, fake)
			newer := testPublishRequest()
			newer.RequestToken = "newer-key"
			err := publisher.PublishSecret(t.Context(), testPublishRequest(), func(ctx context.Context) error {
				return publisher.PublishSecret(ctx, newer, confirmed)
			})
			require.ErrorContains(t, err, "InvalidParameterException")
			require.Equal(t, "newer-key", fake.currentVersionID())
		})
	}
}

func TestPublishSecretNotConfirmed(t *testing.T) {
	t.Parallel()
	fake := newFakeAWSWithSecret()
	err := newTestAWSPublisher(t, fake).PublishSecret(t.Context(), testPublishRequest(), func(context.Context) error {
		return errAttemptEnded
	})
	require.ErrorIs(t, err, errAttemptEnded)
	require.Equal(t, []string{"DescribeSecret"}, fake.takeOperations())
}

func TestPublishSecretAssumesRole(t *testing.T) {
	t.Parallel()
	fake := newFakeAWSWithSecret()
	require.NoError(t, newTestAWSPublisher(t, fake).PublishSecret(t.Context(), testPublishRequest(), confirmed))
	require.Equal(t, "AssumeRole", fake.assumeRoleForm.Get("Action"))
	require.Equal(t, testSettings().GetRoleArn(), fake.assumeRoleForm.Get("RoleArn"))
	require.Equal(t, "external-id", fake.assumeRoleForm.Get("ExternalId"))
	require.Equal(t, "temporal-credential-rotation", fake.assumeRoleForm.Get("RoleSessionName"))
	require.Len(t, fake.calls, 3)
	for _, call := range fake.calls {
		require.Contains(t, call.header.Get("Authorization"), "Credential=ASSUMEDKEY/", call.operation)
		require.Equal(t, "assumed-session", call.header.Get("X-Amz-Security-Token"), call.operation)
	}
}

func TestPublishSecretWithoutRole(t *testing.T) {
	t.Parallel()
	fake := newFakeAWSWithSecret()
	request := testPublishRequest()
	request.RoleARN, request.ExternalID = "", ""
	require.NoError(t, newTestAWSPublisher(t, fake).PublishSecret(t.Context(), request, confirmed))
	require.Nil(t, fake.assumeRoleForm)
	require.Len(t, fake.calls, 3)
	for _, call := range fake.calls {
		require.Contains(t, call.header.Get("Authorization"), "Credential=SERVERKEY/", call.operation)
	}
}

func TestPublishSecretErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		fake        *fakeAWS
		failureType credentialrotationspb.CredentialRotationFailureType
		code        string
	}{
		{
			name:        "role denied",
			fake:        &fakeAWS{assumeRole: xmlError("AccessDenied")},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ASSUME_ROLE,
			code:        "AccessDenied",
		},
		{
			name:        "role times out",
			fake:        &fakeAWS{assumeRole: waitForCancel},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_TIMEOUT,
		},
		{
			name:        "request token conflict",
			fake:        &fakeAWS{operations: map[string]http.HandlerFunc{"PutSecretValue": jsonError("ResourceExistsException", "")}},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_REQUEST_TOKEN_CONFLICT,
			code:        "ResourceExistsException",
		},
		{
			name:        "secret not found",
			fake:        &fakeAWS{operations: map[string]http.HandlerFunc{"PutSecretValue": jsonError("ResourceNotFoundException", "")}},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_SECRET_NOT_FOUND,
			code:        "ResourceNotFoundException",
		},
		{
			name:        "access denied",
			fake:        &fakeAWS{operations: map[string]http.HandlerFunc{"PutSecretValue": jsonError("AccessDeniedException", "")}},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED,
			code:        "AccessDeniedException",
		},
		{
			name:        "throttled",
			fake:        &fakeAWS{operations: map[string]http.HandlerFunc{"PutSecretValue": jsonError("ThrottlingException", "")}},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_THROTTLED,
			code:        "ThrottlingException",
		},
		{
			name:        "version limit",
			fake:        &fakeAWS{operations: map[string]http.HandlerFunc{"PutSecretValue": jsonError("LimitExceededException", "")}},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_THROTTLED,
			code:        "LimitExceededException",
		},
		{
			name:        "publish times out",
			fake:        &fakeAWS{operations: map[string]http.HandlerFunc{"PutSecretValue": waitForCancel}},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_TIMEOUT,
		},
		{
			name:        "lookup denied",
			fake:        &fakeAWS{operations: map[string]http.HandlerFunc{"DescribeSecret": jsonError("AccessDeniedException", "")}},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED,
			code:        "AccessDeniedException",
		},
		{
			name: "label move denied",
			fake: &fakeAWS{operations: map[string]http.HandlerFunc{
				"PutSecretValue":           func(w http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprint(w, "{}") },
				"UpdateSecretVersionStage": jsonError("AccessDeniedException", ""),
			}},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED,
			code:        "AccessDeniedException",
		},
		{
			name:        "encryption failure",
			fake:        &fakeAWS{operations: map[string]http.HandlerFunc{"PutSecretValue": jsonError("EncryptionFailure", "")}},
			failureType: credentialrotationspb.CREDENTIAL_ROTATION_FAILURE_TYPE_OTHER,
			code:        "EncryptionFailure",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			err := newTestAWSPublisher(t, tc.fake).PublishSecret(ctx, testPublishRequest(), confirmed)
			var rotationErr *rotationError
			require.ErrorAs(t, err, &rotationErr)
			require.Equal(t, tc.failureType, rotationErr.failureType)
			require.Equal(t, tc.code, rotationErr.code)
			require.NotEmpty(t, rotationErr.message)
		})
	}
}

func TestPublishSecretErrorDropsToken(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"DescribeSecret", "PutSecretValue", "UpdateSecretVersionStage"} {
		for _, code := range []string{"InvalidRequestException", testToken} {
			fake := newFakeAWSWithSecret()
			fake.operations = map[string]http.HandlerFunc{operation: jsonError(code, "bad value "+testToken)}
			err := newTestAWSPublisher(t, fake).PublishSecret(t.Context(), testPublishRequest(), confirmed)
			require.Error(t, err)
			for _, format := range []string{"%s", "%v", "%+v", "%#v"} {
				require.NotContains(t, fmt.Sprintf(format, err), testToken)
			}
		}
	}
}
