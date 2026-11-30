package ereserver

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/google/pprof/profile"
	"google.golang.org/protobuf/proto"

	"github.com/han0110/provoor/pkg/ereserver/api"
)

const (
	estimateMethod = "ExecuteEstimatedCost"
	profileMethod  = "Profile"
	guestPanicked  = "guest panicked"
)

func TestCalls(t *testing.T) {
	stdin := []byte("stateless input")
	peakHeapBytes, peakStackBytes := uint64(4096), uint64(512)
	cost := map[string]uint64{"main": 7, "memory": 3}
	// The calls and cost sample types are not components.
	pprof := encodePprof(t, []string{"calls", "cost", "cost.main", "cost.memory"}, []int64{1, 10, 7, 3}, []int64{2, 5, 4, 1})
	estimateOk := func(ok *api.ExecuteEstimatedCostOk) proto.Message {
		return &api.ExecuteEstimatedCostResponse{Result: &api.ExecuteEstimatedCostResponse_Ok{Ok: ok}}
	}

	profileOk := func(ok *api.ProfileOk) proto.Message {
		return &api.ProfileResponse{Result: &api.ProfileResponse_Ok{Ok: ok}}
	}
	for _, tc := range []struct {
		name      string
		method    string
		status    int
		response  proto.Message
		want      *CostEstimation
		wantPprof []byte
		wantGuest string
		wantErr   string
	}{
		{name: "estimate", method: estimateMethod, response: estimateOk(&api.ExecuteEstimatedCostOk{Cost: cost, PeakHeapBytes: &peakHeapBytes}), want: &CostEstimation{Cost: cost, PeakHeapBytes: &peakHeapBytes}},
		{name: "estimate without cost", method: estimateMethod, response: estimateOk(&api.ExecuteEstimatedCostOk{PeakHeapBytes: &peakHeapBytes}), wantErr: "no cost"},
		{name: "estimate guest failure", method: estimateMethod, response: &api.ExecuteEstimatedCostResponse{Result: &api.ExecuteEstimatedCostResponse_Err{Err: guestPanicked}}, wantGuest: guestPanicked},
		{name: "estimate transport failure", method: estimateMethod, status: http.StatusInternalServerError, wantErr: "status 500: prover died"},
		{
			name: "profile", method: profileMethod,
			response:  profileOk(&api.ProfileOk{Pprof: pprof, PeakStackBytes: peakStackBytes, PeakHeapBytes: peakHeapBytes}),
			want:      &CostEstimation{Cost: map[string]uint64{"main": 11, "memory": 4}, PeakHeapBytes: &peakHeapBytes, PeakStackBytes: &peakStackBytes},
			wantPprof: pprof,
		},
		{name: "profile without cost sample type", method: profileMethod, response: profileOk(&api.ProfileOk{Pprof: encodePprof(t, []string{"calls", "cost"}, []int64{1, 10})}), wantErr: "no cost"},
		{name: "malformed pprof", method: profileMethod, response: profileOk(&api.ProfileOk{Pprof: []byte("not a pprof profile")}), wantErr: "decoding the pprof profile"},
		{name: "profile guest failure", method: profileMethod, response: &api.ProfileResponse{Result: &api.ProfileResponse_Err{Err: guestPanicked}}, wantGuest: guestPanicked},
		{name: "profile transport failure", method: profileMethod, status: http.StatusInternalServerError, wantErr: "profile status 500: prover died"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/twirp/api.ZkvmService/"+tc.method {
					t.Errorf("request = %s %s", r.Method, r.URL.Path)
				}

				if got := r.Header.Get("Content-Type"); got != "application/protobuf" {
					t.Errorf("Content-Type = %q, want application/protobuf", got)
				}

				raw, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)

					return
				}
				// Both requests share one wire format.
				var request api.ProfileRequest
				if err = proto.Unmarshal(raw, &request); err != nil || !bytes.Equal(request.GetInputStdin(), stdin) || request.InputProofs != nil {
					t.Errorf("request = %+v, %v, want stdin %q and no proofs", &request, err, stdin)
				}

				if tc.status != 0 {
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte("prover died"))

					return
				}

				body, err := proto.Marshal(tc.response)
				if err != nil {
					t.Error(err)
				}

				_, _ = w.Write(body)
			}))
			t.Cleanup(server.Close)
			client := &Client{BaseURL: server.URL, HTTP: server.Client()}

			var (
				got      *CostEstimation
				gotPprof []byte
				err      error
			)

			if tc.method == profileMethod {
				var profiled *CostProfile
				if profiled, err = client.Profile(t.Context(), stdin); err == nil {
					got, gotPprof = &profiled.CostEstimation, profiled.Pprof
				}
			} else {
				got, err = client.ExecuteEstimatedCost(t.Context(), stdin)
			}

			var guest *GuestError
			switch {
			case tc.want != nil:
				if err != nil || !reflect.DeepEqual(got, tc.want) || !bytes.Equal(gotPprof, tc.wantPprof) {
					t.Errorf("result = %+v, %x, %v, want %+v, %x", got, gotPprof, err, tc.want, tc.wantPprof)
				}
			case tc.wantGuest != "":
				if !errors.As(err, &guest) || guest.Message != tc.wantGuest {
					t.Errorf("err = %v, want the guest error %q", err, tc.wantGuest)
				}
			case errors.As(err, &guest) || err == nil || !strings.Contains(err.Error(), tc.wantErr):
				t.Errorf("err = %v, want a transport error with %q", err, tc.wantErr)
			}
		})
	}
}

// encodePprof encodes one sample type per name and one sample per list of values.
func encodePprof(t *testing.T, names []string, samples ...[]int64) []byte {
	t.Helper()

	pprof := &profile.Profile{}
	for _, name := range names {
		pprof.SampleType = append(pprof.SampleType, &profile.ValueType{Type: name})
	}

	for _, values := range samples {
		pprof.Sample = append(pprof.Sample, &profile.Sample{Value: values})
	}

	var encoded bytes.Buffer
	if err := pprof.WriteUncompressed(&encoded); err != nil {
		t.Fatal(err)
	}

	return encoded.Bytes()
}
