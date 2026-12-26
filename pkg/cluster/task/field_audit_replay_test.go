package task_test

import (
	"bytes"
	"encoding/json"
	"github.com/pingcap/tiup/pkg/cluster/ctxt"
	op "github.com/pingcap/tiup/pkg/cluster/operation"
	"github.com/pingcap/tiup/pkg/cluster/spec"
	"github.com/stretchr/testify/require"
	"os"
	"path/filepath"
	"testing"
)

func TestTimezoneFieldAuditReplay(t *testing.T) {
	base := os.Getenv("TIMEZONE_FIELD_INPUTS")
	if base == "" {
		t.Skip("requires local field-evidence buffers")
	}
	read := func(name string) []byte {
		b, err := os.ReadFile(filepath.Join(base, name))
		require.NoError(t, err)
		return b
	}
	checked := read("10.101.20.130.stdout")
	reference := read("10.101.20.94.stdout")
	banner := read("banner-from-tar.stdout")
	require.True(t, json.Valid(checked))
	require.False(t, json.Valid(reference))
	require.Len(t, banner, 827)
	require.True(t, bytes.HasPrefix(reference, banner))
	ctx, _ := investigationContext()
	topo := &spec.Specification{PDServers: []*spec.PDSpec{{Host: "10.101.20.94"}}}
	ctxt.GetInner(ctx).SetOutputs("10.101.20.94", reference, nil)
	result := op.CheckTimeZone(ctx, topo, "10.101.20.130", checked)
	require.Len(t, result, 1)
	require.EqualError(t, result[0].Err, "invalid character '#' looking for beginning of value")
	t.Logf("Unmodified field buffers: %v", result[0].Err)
	// Local diagnostic control only: remove exactly the output independently observed for tar.
	cleanReference := reference[len(banner):]
	require.True(t, json.Valid(cleanReference))
	ctxt.GetInner(ctx).SetOutputs("10.101.20.94", cleanReference, nil)
	result = op.CheckTimeZone(ctx, topo, "10.101.20.130", checked)
	require.Len(t, result, 1)
	require.NoError(t, result[0].Err)
	require.Equal(t, "time zone is the same as the first PD machine: Asia/Hong_Kong", result[0].Msg)
	t.Logf("Removing only the independently observed 827-byte banner: %s", result[0].Msg)
}
