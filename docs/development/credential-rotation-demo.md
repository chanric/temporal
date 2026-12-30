# Credential rotation demo

This runbook shows a local Temporal server rotating the API key that a worker reads from AWS Secrets Manager. The
worker keeps running while its key changes. The full demo takes about 15 minutes.

You need an AWS identity that can create a secret and an IAM role, and the `aws`, `temporal` and `jq` command-line
tools. Use a test account. Local connections have no TLS, so run every step on one machine.

## 1. Create the AWS resources

Create the secret once:

```bash
aws secretsmanager create-secret --region us-west-2 --name credential-rotation-demo
```

Run this block in every terminal that the demo uses:

```bash
export AWS_REGION=us-west-2
export EXTERNAL_ID=credential-rotation-demo
export ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
export SECRET_ARN=$(aws secretsmanager describe-secret --secret-id credential-rotation-demo --query ARN --output text)
export ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/credential-rotation-demo"
```

Create a role that can replace this secret's value but not read it. Any identity in your account that is allowed to assume roles can use
it with the external ID:

```bash
aws iam create-role --role-name credential-rotation-demo --assume-role-policy-document "$(jq -n \
  --arg principal "arn:aws:iam::${ACCOUNT_ID}:root" --arg externalId "$EXTERNAL_ID" \
  '{Version: "2012-10-17", Statement: [{Effect: "Allow", Action: "sts:AssumeRole", Principal: {AWS: $principal},
    Condition: {StringEquals: {"sts:ExternalId": $externalId}}}]}')"
```

```bash
aws iam put-role-policy --role-name credential-rotation-demo --policy-name write-secret --policy-document "$(jq -n \
  --arg secret "$SECRET_ARN" \
  '{Version: "2012-10-17", Statement: [{Effect: "Allow", Resource: $secret, Action: [
    "secretsmanager:DescribeSecret", "secretsmanager:PutSecretValue", "secretsmanager:UpdateSecretVersionStage"]}]}')"
```

`echo $SECRET_ARN` prints an ARN that ends in a hyphen and six characters.

## 2. Turn the feature on

Add the settings to the local development config. Don't commit this edit:

```bash
cat >> config/dynamicconfig/development-sql.yaml <<'CONFIG'
credentialRotation.enabled:
  - value: true
credentialRotation.signingKeyFile:
  - value: /tmp/temporal-jwt-test/private-key.pem
credentialRotation.signingKeyID:
  - value: test-key-1
credentialRotation.minInterval:
  - value: 1m
credentialRotation.minOverlap:
  - value: 1m
credentialRotation.defaultKeyLifetime:
  - value: 5m
credentialRotation.defaultRotateAtPercent:
  - value: 60
CONFIG
```

The signing key is the one `make start-jwt` generates. The server's JWKS holds its public key, so the server accepts
the API keys that it issues.

## 3. Start the server

```bash
make start-jwt 2>&1 | tee /tmp/credential-rotation-server.log
```

The rotation only publishes keys that this server accepts. If `describe` shows
`CREDENTIAL_ROTATION_FAILURE_TYPE_KEY_REFUSED` later, the signing key or key ID doesn't match the JWKS.

The server keeps its data in memory. Restarting it removes the namespace and the rotation.

Open a second terminal in this repository and run the export block from step 1. Administration goes through the
internal frontend on port 7236, which does not ask for a key:

```bash
make tdbg
temporal operator namespace create --address 127.0.0.1:7236 -n demo
alias rotation='./tdbg --address 127.0.0.1:7236 --namespace demo credential-rotation'
```

## 4. Create the rotation

Omit both timing flags to use the local defaults from step 2. The first key is issued immediately. Each key lasts
five minutes, and the next rotation is due after three minutes (60% of five minutes).

```bash
rotation create --secret-arn "$SECRET_ARN" --role-arn "$ROLE_ARN" --external-id "$EXTERNAL_ID"
```

You can also pass `--rotate-every 3m --key-lifetime 5m` to select the same schedule explicitly. The server
resolves omitted values once at creation. Later changes to defaults apply only to new rotations.

Without the demo overrides, the built-in defaults give these schedules. The CLI accepts Go durations, so
use `720h` for 30 days.

| Timing flags | Rotate every | Key lifetime | Planned overlap |
|---|---:|---:|---:|
| Neither | 24 days | 30 days | 6 days |
| `--key-lifetime 720h` | 24 days | 30 days | 6 days |
| `--rotate-every 720h` | 30 days | 37 days | 7 days |
| `--rotate-every 720h --key-lifetime 840h` | 30 days | 35 days | 5 days |

With only the lifetime set, rotation is due at 80% of that lifetime. With only the interval set, the server
adds 25% of the interval to get the lifetime, up to seven extra days. Publishing delays reduce the time
workers have to switch keys.

A new role can take a few seconds to work. Until then the rotation retries on its own:

```bash
rotation describe --secret-arn "$SECRET_ARN"
```

Check that `settings.rotateEvery` is `180s` and `settings.keyLifetime` is `300s`. The rotation reaches
`CREDENTIAL_ROTATION_STATE_SCHEDULED`, `currentKeyId` is set and the key's state becomes `STATE_PUBLISHED`.
Keys are listed by ID only.

Save the first key for step 6 without printing it:

```bash
FIRST_KEY=$(aws secretsmanager get-secret-value --secret-id "$SECRET_ARN" --query SecretString --output text)
```

## 5. Run the worker through several rotations

Use a worker that loads its client options with the
[`contrib/aws/secretsmanager`](https://pkg.go.dev/go.temporal.io/sdk/contrib/aws/secretsmanager) extension. The demo
worker also runs one workflow every second and counts failures. Open a third terminal in the `samples-go` checkout that
has `credential-rotation/worker` and run the export block from step 1. Your AWS identity must be able to read the secret.

Until the extension is released, use the local SDK worktree. From the samples worktree, create the local Go workspace
only if it does not exist yet. Keep `go.work` and `go.work.sum` local.

```bash
test -f go.work || go work init . ../sdk_go_credential_rotation/contrib/aws/secretsmanager
go list -m -f '{{.Dir}}' go.temporal.io/sdk/contrib/aws/secretsmanager
```

Check that the path points to the SDK worktree. Set the regular cache interval to ten minutes so the JWT's
`refresh_after` claim triggers the first refresh.

```bash
export TEMPORAL_ADDRESS=127.0.0.1:7233 TEMPORAL_NAMESPACE=demo TEMPORAL_TLS=false
export TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_ID=$SECRET_ARN
export SECRETS_MANAGER_TTL=600
go run ./credential-rotation/worker
```

Look for `Workflow completed: completed=N failed=0`. Each key lasts five minutes. Temporal normally publishes the next
key three minutes after issuance, at the time indicated by `refresh_after`. The worker uses the default extension.
It checks AWS on the first lookup after that time plus up to 12 seconds of jitter. If AWS still returns the old key,
the worker schedules another check within 30 seconds. Look for
`Fetched updated AWS Secrets Manager secret` and compare its `VersionID` with `currentKeyId` from
`rotation describe --secret-arn "$SECRET_ARN"`.
The failure count should stay at zero across the change.

## 6. Show that the old key stops working

Five minutes after step 4, call the server with the first key and then the current one:

```bash
temporal workflow list --address 127.0.0.1:7233 -n demo --tls=false --api-key "$FIRST_KEY" --limit 1
```

```bash
temporal workflow list --address 127.0.0.1:7233 -n demo --tls=false --limit 1 \
  --api-key "$(aws secretsmanager get-secret-value --secret-id "$SECRET_ARN" --query SecretString --output text)"
```

Expected: `Request unauthorized` for the first key and a workflow for the current one.

## 7. Break and restore access

Remove the role's permission. IAM changes can take a minute to apply. Then ask for a new key:

```bash
aws iam delete-role-policy --role-name credential-rotation-demo --policy-name write-secret
```

```bash
rotation rotate-now --secret-arn "$SECRET_ARN"
rotation describe --secret-arn "$SECRET_ARN"
```

Run `describe` again if it still shows `CREDENTIAL_ROTATION_STATE_ROTATING`.

Expected: `CREDENTIAL_ROTATION_STATE_BACKING_OFF`, with a `lastFailure` of type
`CREDENTIAL_ROTATION_FAILURE_TYPE_ACCESS_DENIED`. The worker keeps completing workflows with the current key. If the
key was published anyway, the change had not applied yet. Run `rotate-now` again.

Run the `put-role-policy` command from step 1 again before the current key expires. The rotation publishes the
pending key within seconds of the permission applying, and `lastFailure` is cleared.

## 8. Check that no key was logged

Every API key starts with `eyJ`:

```bash
grep -c eyJ /tmp/credential-rotation-server.log
```

Expected: `0`.

## 9. Clean up

Stop the rotation first, because it would keep writing to the secret:

```bash
rotation delete --secret-arn "$SECRET_ARN"
```

The command prints the time at which workers lose access. Once the last key expires, the extension reports
`API key from AWS Secrets Manager has expired` if AWS still returns that key.

Stop the worker and the server, then remove the AWS resources. The secret can be restored for seven days:

```bash
aws iam delete-role-policy --role-name credential-rotation-demo --policy-name write-secret
aws iam delete-role --role-name credential-rotation-demo
aws secretsmanager delete-secret --secret-id "$SECRET_ARN" --recovery-window-in-days 7
```

Remove the settings that step 2 added to `config/dynamicconfig/development-sql.yaml`.
