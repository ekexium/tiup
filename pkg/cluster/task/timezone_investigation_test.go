package task_test

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tiup/pkg/cluster/ctxt"
	"github.com/pingcap/tiup/pkg/cluster/executor"
	op "github.com/pingcap/tiup/pkg/cluster/operation"
	"github.com/pingcap/tiup/pkg/cluster/spec"
	"github.com/pingcap/tiup/pkg/cluster/task"
	logprinter "github.com/pingcap/tiup/pkg/logger/printer"
	"github.com/stretchr/testify/require"
)

func investigationContext() (context.Context, *logprinter.Logger) {
	logger := logprinter.NewLogger("plain")
	logger.SetStdout(io.Discard)
	logger.SetStderr(io.Discard)
	return ctxt.New(context.Background(), 4, logger), logger
}

func TestTimezoneInvestigationSSH(t *testing.T) {
	base := os.Getenv("TIMEZONE_EXPERIMENT_DIR")
	if base == "" {
		t.Skip("requires isolated local sshd runner")
	}
	port, err := strconv.Atoi(os.Getenv("TIMEZONE_EXPERIMENT_PORT"))
	require.NoError(t, err)
	clean, err := os.ReadFile(filepath.Join(base, "insight-direct.stdout"))
	require.NoError(t, err)
	require.True(t, json.Valid(clean))
	topology := &spec.Specification{PDServers: []*spec.PDSpec{{Host: "reference-pd"}}}
	const expected = "invalid character '#' looking for beginning of value"
	for _, backend := range []executor.SSHType{executor.SSHTypeBuiltin, executor.SSHTypeSystem} {
		for _, mode := range []string{"clean", "stdout", "stderr"} {
			t.Run(string(backend)+"/"+mode, func(t *testing.T) {
				require.NoError(t, os.WriteFile(filepath.Join(base, "mode"), []byte(mode), 0600))
				ctx, logger := investigationContext()
				e, err := executor.New(backend, false, executor.SSHConfig{
					Host: "127.0.0.1", Port: port, User: "eke",
					KeyFile: filepath.Join(base, "client_key"), Timeout: 5 * time.Second,
				})
				require.NoError(t, err)
				ctxt.GetInner(ctx).SetExecutor("127.0.0.1", e)
				collect := task.NewBuilder(logger).Shell("127.0.0.1", os.Getenv("TIMEZONE_INSIGHT_BIN"), "", false).Build()
				require.NoError(t, collect.Execute(ctx))
				stdout, stderr, found := ctxt.GetInner(ctx).GetOutputs("127.0.0.1")
				require.True(t, found)
				prefix := strings.HasPrefix(string(stdout), "# timezone investigation startup message\n")
				require.Equal(t, mode == "stdout", prefix)
				require.Equal(t, mode != "stdout", json.Valid(stdout))
				if mode == "stderr" {
					require.Contains(t, string(stderr), "# timezone investigation startup message")
				}
				require.NoError(t, os.WriteFile(filepath.Join(base, string(backend)+"-"+mode+".stdout"), stdout, 0600))
				require.NoError(t, os.WriteFile(filepath.Join(base, string(backend)+"-"+mode+".stderr"), stderr, 0600))

				// General checks decode only the checked node's own input.
				general := op.CheckSystemInfo(&op.CheckOptions{}, clean)
				for _, r := range general {
					if r.Err != nil {
						require.NotContains(t, r.Err.Error(), "looking for beginning of value")
					}
				}

				// Scale-out node is healthy; only the reference PD's remote stdout is varied.
				ctxt.GetInner(ctx).SetOutputs("reference-pd", stdout, stderr)
				result := op.CheckTimeZone(ctx, topology, "scaleout-node", clean)
				require.Len(t, result, 1)
				if mode == "stdout" {
					require.EqualError(t, result[0].Err, expected)
				} else {
					require.NoError(t, result[0].Err)
				}
				t.Logf("reference-PD input: backend=%s mode=%s stdout_valid=%v timezone_error=%v", backend, mode, json.Valid(stdout), result[0].Err)

				// The same error can also originate from the checked node's own stdout.
				ctxt.GetInner(ctx).SetOutputs("reference-pd", clean, nil)
				result = op.CheckTimeZone(ctx, topology, "scaleout-node", stdout)
				require.Len(t, result, 1)
				if mode == "stdout" {
					require.EqualError(t, result[0].Err, expected)
				} else {
					require.NoError(t, result[0].Err)
				}
				t.Logf("checked-node input: backend=%s mode=%s timezone_error=%v", backend, mode, result[0].Err)
			})
		}
	}
}

func TestTimezoneInvestigationInputControls(t *testing.T) {
	clean := []byte(`{"sysinfo":{"node":{"timezone":"Asia/Shanghai"}}}`)
	t.Run("hash-inside-json-string", func(t *testing.T) {
		ctx, _ := investigationContext()
		value := []byte("{\"sysinfo\":{\"node\":{\"timezone\":\"# example\\nquoted \\\" timezone\"}}}")
		require.True(t, json.Valid(value))
		ctxt.GetInner(ctx).SetOutputs("pd", value, nil)
		result := op.CheckTimeZone(ctx, &spec.Specification{PDServers: []*spec.PDSpec{{Host: "pd"}}}, "node", value)
		require.Len(t, result, 1)
		require.NoError(t, result[0].Err)
	})
	t.Run("missing-reference-cache-key", func(t *testing.T) {
		ctx, _ := investigationContext()
		ctxt.GetInner(ctx).SetOutputs("pd-management-address", clean, nil)
		result := op.CheckTimeZone(ctx, &spec.Specification{PDServers: []*spec.PDSpec{{Host: "pd-service-address", ManageHost: "pd-management-address"}}}, "node", clean)
		require.Len(t, result, 1)
		require.EqualError(t, result[0].Err, "unexpected end of JSON input")
		t.Logf("Host/ManageHost mismatch produces a different signature: %v", result[0].Err)
	})
	t.Run("task-stages-do-not-overlap", func(t *testing.T) {
		ctx, logger := investigationContext()
		for _, host := range []string{"pd", "node"} {
			ctxt.GetInner(ctx).SetOutputs(host, clean, nil)
		}
		topology := &spec.Specification{PDServers: []*spec.PDSpec{{Host: "pd"}}}
		checks := []*task.StepDisplay{
			task.NewBuilder(logger).CheckSys("pd", "", task.CheckTypeTimeZone, topology, &op.CheckOptions{}).BuildAsStep("pd"),
			task.NewBuilder(logger).CheckSys("node", "", task.CheckTypeTimeZone, topology, &op.CheckOptions{}).BuildAsStep("node"),
		}
		require.NoError(t, task.NewBuilder(logger).ParallelStep("timezone stage", false, checks...).Build().Execute(ctx))
		// Later commands can overwrite the cache, but completed check results are unaffected.
		ctxt.GetInner(ctx).SetOutputs("pd", []byte("# /etc/security/limits.conf\n"), nil)
		results, found := ctxt.GetInner(ctx).GetCheckResults("node")
		require.True(t, found)
		require.Len(t, results, 1)
		require.NoError(t, results[0].(*op.CheckResult).Err)
	})
}
