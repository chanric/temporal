package credentialrotation

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestValidateSettings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		namespace    string
		change       func(s *credentialrotationspb.CredentialRotationSettings)
		roleOptional bool
		err          string
	}{
		{name: "valid"},
		{name: "minimum interval and overlap", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.RotateEvery, s.KeyLifetime = durationpb.New(time.Hour), durationpb.New(75*time.Minute)
		}},
		{name: "other partition and nested name", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.SecretArn = "arn:aws-us-gov:secretsmanager:us-gov-west-1:123456789012:secret:team/worker_key-AbCdEf"
		}},
		{name: "missing ARN", change: func(s *credentialrotationspb.CredentialRotationSettings) { s.SecretArn = "" }, err: "secret ARN"},
		{name: "secret name instead of ARN", change: func(s *credentialrotationspb.CredentialRotationSettings) { s.SecretArn = "worker-key" }, err: "secret ARN"},
		{name: "ARN without suffix", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.SecretArn = "arn:aws:secretsmanager:us-west-2:123456789012:secret:key"
		}, err: "secret ARN"},
		{name: "ARN of another service", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.SecretArn = "arn:aws:ssm:us-west-2:123456789012:secret:worker-key-AbCdEf"
		}, err: "secret ARN"},
		{name: "wildcard ARN", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.SecretArn = "arn:aws:secretsmanager:us-west-2:123456789012:secret:*-AbCdEf"
		}, err: "secret ARN"},
		{name: "longest ARN", change: func(s *credentialrotationspb.CredentialRotationSettings) { s.SecretArn = secretARNOfLength(255) }},
		{name: "long ARN", change: func(s *credentialrotationspb.CredentialRotationSettings) { s.SecretArn = secretARNOfLength(256) }, err: "secret ARN must be at most 255 characters"},
		{name: "short interval", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.RotateEvery = durationpb.New(time.Hour - time.Second)
		}, err: "rotate_every must be at least 1h0m0s"},
		{name: "zero interval", change: func(s *credentialrotationspb.CredentialRotationSettings) { s.RotateEvery = durationpb.New(0) }, err: "rotate_every must be a positive duration"},
		{name: "zero lifetime", change: func(s *credentialrotationspb.CredentialRotationSettings) { s.KeyLifetime = durationpb.New(0) }, err: "key_lifetime must be a positive duration"},
		{name: "malformed duration", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.KeyLifetime = &durationpb.Duration{Seconds: 5000, Nanos: -1}
		}, err: "key_lifetime must be a positive duration"},
		{name: "long interval", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.RotateEvery = durationpb.New(365*24*time.Hour + time.Second)
		}, err: "rotate_every must be at most"},
		{name: "long derived interval", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.RotateEvery, s.KeyLifetime = nil, durationpb.New(500*24*time.Hour)
		}, err: "rotate_every must be at most"},
		{name: "long lifetime", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.RotateEvery, s.KeyLifetime = nil, durationpb.New(2*maxInterval)
		}, err: "key_lifetime must be less than"},
		{name: "short overlap", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.KeyLifetime = durationpb.New(75*time.Minute - time.Second)
		}, err: "key_lifetime must exceed rotate_every by at least 15m0s"},
		{name: "expires before rotation", change: func(s *credentialrotationspb.CredentialRotationSettings) { s.KeyLifetime = durationpb.New(time.Minute) }, err: "key_lifetime must exceed rotate_every"},
		{name: "overlap equal to interval", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.KeyLifetime = durationpb.New(2 * time.Hour)
		}, err: "key_lifetime must be less than twice rotate_every"},
		{name: "missing role", change: func(s *credentialrotationspb.CredentialRotationSettings) { s.RoleArn = "" }, err: "role ARN and external ID are required"},
		{name: "missing external ID", change: func(s *credentialrotationspb.CredentialRotationSettings) { s.ExternalId = "" }, err: "role ARN and external ID are required"},
		{name: "role is a user", change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.RoleArn = "arn:aws:iam::123456789012:user/rotation"
		}, err: "role ARN is not valid"},
		{name: "optional role", roleOptional: true, change: func(s *credentialrotationspb.CredentialRotationSettings) {
			s.RoleArn, s.ExternalId = "", ""
		}},
		{name: "optional external ID", roleOptional: true, change: func(s *credentialrotationspb.CredentialRotationSettings) { s.ExternalId = "" }},
		{name: "external ID without role", roleOptional: true, change: func(s *credentialrotationspb.CredentialRotationSettings) { s.RoleArn = "" }, err: "external ID requires a role ARN"},
		{name: "system namespace", namespace: "temporal-system", err: "namespace"},
		{name: "namespace with separator", namespace: "team:prod", err: "namespace"},
		{name: "missing namespace", namespace: " ", err: "namespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			validationConfig := testConfig()
			validationConfig.RequireRoleAndExternalID = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(!tc.roleOptional)
			settings := testSettings()
			if tc.change != nil {
				tc.change(settings)
			}
			namespaceName := testNamespace
			if tc.namespace != "" {
				namespaceName = tc.namespace
			}
			validated, err := validateSettings(namespaceName, settings, validationConfig)
			if tc.err != "" {
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			protorequire.ProtoEqual(t, settings, validated)
		})
	}
}

func TestRotationTimingDefaults(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	for _, tc := range []struct {
		name                       string
		rotateEvery, keyLifetime   *durationpb.Duration
		wantInterval, wantLifetime time.Duration
	}{
		{"neither", nil, nil, 24 * day, 30 * day},
		{"only lifetime", nil, durationpb.New(60 * day), 48 * day, 60 * day},
		{"only interval", durationpb.New(7 * day), nil, 7 * day, 7*day + 42*time.Hour},
		{"capped extra time", durationpb.New(30 * day), nil, 30 * day, 37 * day},
		{"both", durationpb.New(30 * day), durationpb.New(40 * day), 30 * day, 40 * day},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			settings := testSettings()
			settings.RotateEvery, settings.KeyLifetime = tc.rotateEvery, tc.keyLifetime
			resolved, err := validateSettings(testNamespace, settings, testConfig())
			require.NoError(t, err)
			want := testSettings()
			want.RotateEvery, want.KeyLifetime = durationpb.New(tc.wantInterval), durationpb.New(tc.wantLifetime)
			protorequire.ProtoEqual(t, want, resolved)
			require.Same(t, tc.rotateEvery, settings.GetRotateEvery())
			require.Same(t, tc.keyLifetime, settings.GetKeyLifetime())
		})
	}
}

func TestRotationTimingConfig(t *testing.T) {
	t.Parallel()
	config := testConfig()
	config.MaxDefaultOverlap = dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Hour)
	settings := testSettings()
	settings.RotateEvery, settings.KeyLifetime = durationpb.New(24*time.Hour), nil
	resolved, err := validateSettings(testNamespace, settings, config)
	require.NoError(t, err)
	require.Equal(t, 25*time.Hour, resolved.GetKeyLifetime().AsDuration())

	config.DefaultRotateAtPercent = dynamicconfig.GetIntPropertyFnFilteredByNamespace(0)
	_, err = validateSettings(testNamespace, settings, config)
	require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
	_, err = validateSettings(testNamespace, testSettings(), config)
	require.NoError(t, err)
}

func secretARNOfLength(length int) string {
	padding := strings.Repeat("a", length-len(testSecretARN))
	return strings.Replace(testSecretARN, "worker-key", "worker-key"+padding, 1)
}

func TestValidateSettingsWithoutMinimums(t *testing.T) {
	t.Parallel()
	validationConfig := testConfig()
	validationConfig.MinInterval = dynamicconfig.GetDurationPropertyFnFilteredByNamespace(0)
	validationConfig.MinOverlap = dynamicconfig.GetDurationPropertyFnFilteredByNamespace(0)
	settings := testSettings()
	settings.KeyLifetime = settings.RotateEvery
	_, err := validateSettings(testNamespace, settings, validationConfig)
	require.ErrorContains(t, err, "key_lifetime must exceed rotate_every by at least 1s")
}

func TestValidateSettingsDefaultSubject(t *testing.T) {
	t.Parallel()
	for secretARN, subject := range map[string]string{
		testSecretARN: "worker-key",
		"arn:aws:secretsmanager:us-west-2:123456789012:secret:team/key-AbCdEf": "team/key",
	} {
		settings := testSettings()
		settings.SecretArn, settings.Subject = secretARN, ""
		validated, err := validateSettings(testNamespace, settings, testConfig())
		require.NoError(t, err)
		require.Equal(t, subject, validated.GetSubject())
		require.Empty(t, settings.GetSubject())
	}
}
