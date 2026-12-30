package tdbg

import (
	"fmt"
	"time"

	"github.com/urfave/cli/v2"
	"go.temporal.io/server/api/adminservice/v1"
	credentialrotationspb "go.temporal.io/server/api/credentialrotation/v1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// AdminCreateCredentialRotation creates a rotation and prints it as JSON.
func AdminCreateCredentialRotation(c *cli.Context, clientFactory ClientFactory) error {
	namespaceName, secretARN, err := getCredentialRotationOptions(c)
	if err != nil {
		return err
	}
	ctx, cancel := newContext(c)
	defer cancel()

	settings := &credentialrotationspb.CredentialRotationSettings{
		SecretArn:  secretARN,
		RoleArn:    c.String(FlagRoleARN),
		ExternalId: c.String(FlagExternalID),
		Subject:    c.String(FlagSubject),
	}
	if c.IsSet(FlagRotateEvery) {
		settings.RotateEvery = durationpb.New(c.Duration(FlagRotateEvery))
	}
	if c.IsSet(FlagKeyLifetime) {
		settings.KeyLifetime = durationpb.New(c.Duration(FlagKeyLifetime))
	}
	response, err := clientFactory.AdminClient(c).CreateCredentialRotation(ctx, &adminservice.CreateCredentialRotationRequest{
		Namespace: namespaceName,
		Settings:  settings,
	})
	if err != nil {
		return fmt.Errorf("unable to create credential rotation: %w", err)
	}
	prettyPrintJSONObject(c, response.GetInfo())
	return nil
}

// AdminDescribeCredentialRotation prints a rotation as JSON.
func AdminDescribeCredentialRotation(c *cli.Context, clientFactory ClientFactory) error {
	namespaceName, secretARN, err := getCredentialRotationOptions(c)
	if err != nil {
		return err
	}
	ctx, cancel := newContext(c)
	defer cancel()

	response, err := clientFactory.AdminClient(c).DescribeCredentialRotation(ctx, &adminservice.DescribeCredentialRotationRequest{
		Namespace: namespaceName,
		SecretArn: secretARN,
	})
	if err != nil {
		return fmt.Errorf("unable to describe credential rotation: %w", err)
	}
	prettyPrintJSONObject(c, response.GetInfo())
	return nil
}

// AdminPauseCredentialRotation stops scheduled rotations and warns when workers lose access.
func AdminPauseCredentialRotation(c *cli.Context, clientFactory ClientFactory) error {
	namespaceName, secretARN, err := getCredentialRotationOptions(c)
	if err != nil {
		return err
	}
	ctx, cancel := newContext(c)
	defer cancel()

	response, err := clientFactory.AdminClient(c).PauseCredentialRotation(ctx, &adminservice.PauseCredentialRotationRequest{
		Namespace: namespaceName,
		SecretArn: secretARN,
	})
	if err != nil {
		return fmt.Errorf("unable to pause credential rotation: %w", err)
	}
	prettyPrintJSONObject(c, response.GetInfo())
	if expirationTime := currentKeyExpirationTime(response.GetInfo()); expirationTime != nil {
		_, _ = fmt.Fprintf(c.App.ErrWriter, "Workers lose access at %s unless the rotation is unpaused.\n", formatExpirationTime(expirationTime))
	}
	return nil
}

// AdminUnpauseCredentialRotation resumes scheduled rotations.
func AdminUnpauseCredentialRotation(c *cli.Context, clientFactory ClientFactory) error {
	namespaceName, secretARN, err := getCredentialRotationOptions(c)
	if err != nil {
		return err
	}
	ctx, cancel := newContext(c)
	defer cancel()

	response, err := clientFactory.AdminClient(c).UnpauseCredentialRotation(ctx, &adminservice.UnpauseCredentialRotationRequest{
		Namespace: namespaceName,
		SecretArn: secretARN,
	})
	if err != nil {
		return fmt.Errorf("unable to unpause credential rotation: %w", err)
	}
	prettyPrintJSONObject(c, response.GetInfo())
	return nil
}

// AdminRotateCredentialNow creates a key at once, or retries the pending key.
func AdminRotateCredentialNow(c *cli.Context, clientFactory ClientFactory) error {
	namespaceName, secretARN, err := getCredentialRotationOptions(c)
	if err != nil {
		return err
	}
	ctx, cancel := newContext(c)
	defer cancel()

	response, err := clientFactory.AdminClient(c).RotateCredentialNow(ctx, &adminservice.RotateCredentialNowRequest{
		Namespace: namespaceName,
		SecretArn: secretARN,
	})
	if err != nil {
		return fmt.Errorf("unable to rotate credential now: %w", err)
	}
	prettyPrintJSONObject(c, response.GetInfo())
	return nil
}

// AdminDeleteCredentialRotation stops a rotation and warns when workers lose access.
func AdminDeleteCredentialRotation(c *cli.Context, clientFactory ClientFactory) error {
	namespaceName, secretARN, err := getCredentialRotationOptions(c)
	if err != nil {
		return err
	}
	ctx, cancel := newContext(c)
	defer cancel()

	response, err := clientFactory.AdminClient(c).DeleteCredentialRotation(ctx, &adminservice.DeleteCredentialRotationRequest{
		Namespace: namespaceName,
		SecretArn: secretARN,
	})
	if err != nil {
		return fmt.Errorf("unable to delete credential rotation: %w", err)
	}
	prettyPrintJSONObject(c, response.GetInfo())
	printDeleteNotice(c, response.GetInfo())
	return nil
}

// printDeleteNotice prints when workers lose access. The last key to expire may never have reached the secret, so the
// current key's expiry is printed too when it is earlier.
func printDeleteNotice(c *cli.Context, info *credentialrotationspb.CredentialRotationInfo) {
	currentTime, latestTime := currentKeyExpirationTime(info), info.GetLatestExpirationTime()
	switch {
	case latestTime == nil:
	case currentTime == nil:
		_, _ = fmt.Fprintf(c.App.ErrWriter, "The last key expires at %s.\n", formatExpirationTime(latestTime))
	case currentTime.AsTime().Equal(latestTime.AsTime()):
		_, _ = fmt.Fprintf(c.App.ErrWriter, "Workers lose access at %s.\n", formatExpirationTime(latestTime))
	default:
		_, _ = fmt.Fprintf(c.App.ErrWriter, "Workers can lose access from %s. The last key expires at %s.\n",
			formatExpirationTime(currentTime), formatExpirationTime(latestTime))
	}
}

func getCredentialRotationOptions(c *cli.Context) (namespaceName string, secretARN string, err error) {
	namespaceName, err = getRequiredOption(c, FlagNamespace)
	if err != nil {
		return "", "", err
	}
	secretARN, err = getRequiredOption(c, FlagSecretARN)
	if err != nil {
		return "", "", err
	}
	return namespaceName, secretARN, nil
}

// currentKeyExpirationTime returns the expiry of the key most recently written to the secret, or nil.
func currentKeyExpirationTime(info *credentialrotationspb.CredentialRotationInfo) *timestamppb.Timestamp {
	if info.GetCurrentKeyId() == "" {
		return nil
	}
	for _, key := range info.GetKeys() {
		if key.GetKeyId() == info.GetCurrentKeyId() {
			return key.GetExpirationTime()
		}
	}
	return nil
}

func formatExpirationTime(expirationTime *timestamppb.Timestamp) string {
	return expirationTime.AsTime().Format(time.RFC3339)
}
