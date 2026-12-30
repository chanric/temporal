package credentialrotation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
)

func TestNilLibraryRegisters(t *testing.T) {
	t.Parallel()
	registry := chasm.NewRegistry(log.NewTestLogger())
	require.NoError(t, registry.Register(NewNilLibrary()))

	_, ok := registry.ComponentIDByFqn(Archetype)
	require.True(t, ok)
}
