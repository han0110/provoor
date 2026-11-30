package estimate

import (
	"bytes"
	"strings"
	"testing"

	"github.com/han0110/provoor/pkg/ereserver"
)

func TestStatus(t *testing.T) {
	recorded := &artifact{
		Tests:    map[string]*ereserver.CostEstimation{"profiled": {}, "unfiled": {}, "outside the run": {}},
		Failures: map[string]string{"failed": guestPanicked},
	}

	for _, tc := range []struct {
		kind        Kind
		zkvmVersion string
		want        string
	}{
		{Profile, "v1.3.2-alpha", `{"supported":true,"tests":4,"failures":1,"pending":1,"missing_files":1}`},
		{Profile, "v1.3.0-alpha", `{"supported":false,"tests":4,"failures":1,"pending":1,"missing_files":1}`},
		{Estimate, "v1.3.0-alpha", `{"supported":true,"tests":4,"failures":1,"pending":1,"missing_files":0}`},
	} {
		results, runDir := writeRun(t, tc.zkvmVersion, "profiled", "unfiled", "failed", "pending")
		writeTestArtifact(t, tc.kind.artifactPath(results, "run"), recorded)
		writeFiles(t, map[string]string{Profile.pprofPath(results, "run", "profiled"): "profile"})

		var output bytes.Buffer
		// A shell glob of run directories ends each path in a slash.
		if err := newTestRunner(tc.kind, noDocker).Status(runDir+"/", &output); err != nil || strings.TrimSpace(output.String()) != tc.want {
			t.Errorf("%s status of %s = %s, %v, want %s", tc.kind.Name, tc.zkvmVersion, output.String(), err, tc.want)
		}
	}
}
