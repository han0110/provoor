// Package ereserver estimates the proving cost of a guest program in a local ere-server container.
package ereserver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/google/pprof/profile"
	"google.golang.org/protobuf/proto"

	"github.com/han0110/provoor/pkg/ereserver/api"
)

const (
	executeEstimatedCostPath = "/twirp/api.ZkvmService/ExecuteEstimatedCost"
	profilePath              = "/twirp/api.ZkvmService/Profile"
	// Twirp answers any other content type in a JSON encoding of its own.
	protobufContentType = "application/protobuf"
	errorBodyLimit      = 4096
)

// ereVersions maps a zkVM and its version to the tag of the ere-server image that proves it.
var ereVersions = map[string]map[string]string{
	"openvm": {"v2.1.0-preview": "0.19.4"},
	"zisk": {
		"v1.2.0-alpha": "0.18.0",
		// 77e2aae is an ere revision with no release.
		"v1.3.0-alpha": "77e2aae",
		"v1.3.1-alpha": "0.19.2",
		"v1.3.2-alpha": "0.19.4",
		"v1.4.0-alpha": "0.20.2",
	},
}

// Tag returns the ere-server image tag of a zkVM version. With withProfile, the tag must serve the Profile RPC.
func Tag(zkvm, zkvmVersion string, withProfile bool) (string, error) {
	tag, ok := ereVersions[zkvm][zkvmVersion]
	if !ok || withProfile && !hasProfile(tag) {
		return "", fmt.Errorf("no ere-server image is mapped to zkvm %q version %q", zkvm, zkvmVersion)
	}

	return tag, nil
}

// The Profile RPC starts at ere v0.19.1, and a revision is no release.
func hasProfile(tag string) bool {
	var version [3]int

	_, err := fmt.Sscanf(tag, "%d.%d.%d", &version[0], &version[1], &version[2])

	return err == nil && slices.Compare(version[:], []int{0, 19, 1}) >= 0
}

// Image returns the reference of the ere-server image of a zkVM at tag.
func Image(zkvm, tag string) string {
	return "ghcr.io/eth-act/ere/ere-server-" + zkvm + ":" + tag
}

// CostEstimation is the record of one test in a result file. Its JSON keys are a contract with the benchmarkoor UI.
type CostEstimation struct {
	Cost map[string]uint64 `json:"cost"`
	// PeakHeapBytes is absent when the estimator cannot read the guest heap.
	PeakHeapBytes *uint64 `json:"peak_heap_bytes,omitempty"`
	// Only a profile measures PeakStackBytes.
	PeakStackBytes *uint64 `json:"peak_stack_bytes,omitempty"`
}

// CostProfile is a CostEstimation with the pprof profile of the guest call stacks.
type CostProfile struct {
	CostEstimation
	// Pprof is not gzipped, unlike a pprof file.
	Pprof []byte
}

// GuestError is an exit of the guest program on its input. It is deterministic, and the server keeps serving.
type GuestError struct{ Message string }

func (e *GuestError) Error() string { return e.Message }

// Client calls the Twirp API of an ere-server.
type Client struct {
	// BaseURL is the URL of the server without a path.
	BaseURL string
	// An estimation takes as long as the guest needs, so the context sets its timeout.
	HTTP *http.Client
}

// ExecuteEstimatedCost runs the guest program on stdin and returns its cost. A guest exit returns a *GuestError.
func (c *Client) ExecuteEstimatedCost(ctx context.Context, stdin []byte) (*CostEstimation, error) {
	// Each backend refuses input_proofs for an estimation.
	request := &api.ExecuteEstimatedCostRequest{InputStdin: stdin}

	var response api.ExecuteEstimatedCostResponse
	if err := c.post(ctx, executeEstimatedCostPath, "execute_estimated_cost", request, &response); err != nil {
		return nil, err
	}

	switch result := response.GetResult().(type) {
	case *api.ExecuteEstimatedCostResponse_Ok:
		if len(result.Ok.GetCost()) == 0 {
			return nil, errors.New("execute_estimated_cost returned no cost")
		}

		return &CostEstimation{Cost: result.Ok.GetCost(), PeakHeapBytes: result.Ok.PeakHeapBytes}, nil
	case *api.ExecuteEstimatedCostResponse_Err:
		return nil, &GuestError{Message: result.Err}
	default:
		return nil, errors.New("execute_estimated_cost returned no result")
	}
}

// Profile is ExecuteEstimatedCost with a pprof profile. A guest exit returns a *GuestError.
func (c *Client) Profile(ctx context.Context, stdin []byte) (*CostProfile, error) {
	request := &api.ProfileRequest{InputStdin: stdin}

	var response api.ProfileResponse
	if err := c.post(ctx, profilePath, "profile", request, &response); err != nil {
		return nil, err
	}

	switch result := response.GetResult().(type) {
	case *api.ProfileResponse_Ok:
		cost, err := profileCost(result.Ok.GetPprof())
		if err != nil {
			return nil, err
		}
		// The copies keep the CostEstimation free of references to the response.
		peakHeapBytes, peakStackBytes := result.Ok.GetPeakHeapBytes(), result.Ok.GetPeakStackBytes()

		return &CostProfile{
			CostEstimation: CostEstimation{Cost: cost, PeakHeapBytes: &peakHeapBytes, PeakStackBytes: &peakStackBytes},
			Pprof:          result.Ok.GetPprof(),
		}, nil
	case *api.ProfileResponse_Err:
		return nil, &GuestError{Message: result.Err}
	default:
		return nil, errors.New("profile returned no result")
	}
}

// profileCost ports CostProfile::cost_estimation of
// https://github.com/eth-act/ere/blob/v0.19.4/crates/prover/core/src/cost.rs#L188-L208.
func profileCost(encoded []byte) (map[string]uint64, error) {
	pprof, err := profile.ParseData(encoded)
	if err != nil {
		return nil, fmt.Errorf("decoding the pprof profile: %w", err)
	}

	cost := map[string]uint64{}

	for index, sampleType := range pprof.SampleType {
		component, ok := strings.CutPrefix(sampleType.Type, "cost.")
		if !ok {
			continue
		}

		var sum uint64
		for _, sample := range pprof.Sample {
			sum += uint64(sample.Value[index]) //nolint:gosec // A cost sample is a count, so it is never negative.
		}

		cost[component] = sum
	}

	if len(cost) == 0 {
		return nil, errors.New("profile returned no cost")
	}

	return cost, nil
}

func (c *Client) post(ctx context.Context, path, method string, request, response proto.Message) error {
	payload, err := proto.Marshal(request)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", protobufContentType)

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("%s status %d: %s", method, resp.StatusCode, readBody(resp.Body))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	if err := proto.Unmarshal(body, response); err != nil {
		return fmt.Errorf("decoding the %s response: %w", method, err)
	}

	return nil
}

func readBody(body io.Reader) string {
	raw, _ := io.ReadAll(io.LimitReader(body, errorBodyLimit))

	return strings.TrimSpace(string(raw))
}
