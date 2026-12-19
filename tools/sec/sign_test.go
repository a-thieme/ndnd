package sec

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseInfo(t *testing.T) {
	m, err := parseInfo("")
	require.NoError(t, err)
	require.Nil(t, m)

	m, err = parseInfo("Org Example Testbed Root")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"Org": "Example Testbed Root"}, m)

	m, err = parseInfo("  k \t two  words ")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"k": "two  words"}, m)

	for _, bad := range []string{"keyonly", "  ", " key ", "\t"} {
		_, err = parseInfo(bad)
		require.Error(t, err, bad)
	}
}
