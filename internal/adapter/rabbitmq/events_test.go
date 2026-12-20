package rabbitmq

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"sigs.k8s.io/yaml"

	"github.com/FiapXHacka/fiapx-video-processor/internal/core"
)

const (
	videoID     = "01936f5e-7f00-7aaa-8bbb-ccccdddd0001"
	userID      = "01936f50-0000-7000-8000-000000000042"
	traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
)

var fixedNow = time.Date(2026, 12, 8, 18, 4, 5, 0, time.FixedZone("BRT", -3*3600))

func testJob() core.Job {
	return core.Job{MessageID: "m-1", VideoID: videoID, UserID: userID, SourceKey: "uploads/x", FPS: 1, Attempt: 2, TraceParent: traceParent}
}

// contract compiles the message payload schemas of testdata/asyncapi.yaml, a copy of
// fiapx/docs/contracts/asyncapi.yaml (CI fails if the copy drifts from the platform contract).
func contract(t *testing.T) func(message string) *jsonschema.Schema {
	t.Helper()
	raw, err := os.ReadFile("testdata/asyncapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	asJSON, err := yaml.YAMLToJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(asJSON))
	if err != nil {
		t.Fatal(err)
	}
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft7)
	c.AssertFormat()
	if err := c.AddResource("asyncapi.json", doc); err != nil {
		t.Fatal(err)
	}
	return func(message string) *jsonschema.Schema {
		s, err := c.Compile("asyncapi.json#/components/messages/" + message + "/payload")
		if err != nil {
			t.Fatalf("compiling %s: %v", message, err)
		}
		return s
	}
}

func validate(t *testing.T, schema *jsonschema.Schema, event any) map[string]any {
	t.Helper()
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.Validate(inst); err != nil {
		t.Fatalf("event does not match the contract:\n%s\n%v", body, err)
	}
	var m map[string]any
	_ = json.Unmarshal(body, &m)
	return m
}

func TestEventsMatchTheAsyncAPIContract(t *testing.T) {
	schema := contract(t)
	job := testJob()

	t.Run("video.processing-started", func(t *testing.T) {
		m := validate(t, schema("VideoProcessingStarted"), NewProcessingStarted(job, fixedNow))
		if m["type"] != TypeProcessingStarted || m["dataschema"] != "fiapx/video.processing-started/v1" {
			t.Fatalf("envelope = %v", m)
		}
	})

	t.Run("video.processed", func(t *testing.T) {
		result := core.Result{FrameCount: 180, DurationSeconds: 180.04, ResultKey: core.ResultKey(userID, videoID), SizeBytes: 4 << 20, ProcessingTime: 42 * time.Second}
		m := validate(t, schema("VideoProcessed"), NewProcessed(job, result, "fiapx-videos-local", fixedNow))
		data := m["data"].(map[string]any)
		ref := data["result"].(map[string]any)
		if ref["bucket"] != "fiapx-videos-local" || ref["key"] != "results/"+userID+"/"+videoID+"/frames.zip" || data["processingMs"] != float64(42000) {
			t.Fatalf("data = %v", data)
		}
	})

	t.Run("video.processing-failed for every error code", func(t *testing.T) {
		for _, code := range []core.ErrorCode{core.ErrInvalidVideo, core.ErrVideoTooLong, core.ErrVideoTooLarge,
			core.ErrNoFramesExtracted, core.ErrProcessingTimeout, core.ErrMaxAttempts} {
			failure := &core.ProcessingError{Code: code, Message: "mensagem segura", Err: os.ErrPermission}
			m := validate(t, schema("VideoProcessingFailed"), NewProcessingFailed(job, failure, fixedNow))
			if strings.Contains(string(mustJSON(t, m)), "permission") {
				t.Fatal("the internal cause must not leak into the event")
			}
		}
	})

	t.Run("an unknown error code is rejected by the contract", func(t *testing.T) {
		body := mustJSON(t, NewProcessingFailed(job, &core.ProcessingError{Code: "SOMETHING_NEW", Message: "x"}, fixedNow))
		inst, _ := jsonschema.UnmarshalJSON(bytes.NewReader(body))
		if schema("VideoProcessingFailed").Validate(inst) == nil {
			t.Fatal("the contract test would not catch an error code missing from asyncapi.yaml")
		}
	})
}

func TestEnvelope(t *testing.T) {
	ev := NewProcessingStarted(testJob(), fixedNow)
	if ev.SpecVersion != "1.0" || ev.Source != Source || ev.Subject != videoID || ev.TraceParent != traceParent ||
		ev.DataContentType != "application/json" || ev.Time.Location() != time.UTC {
		t.Fatalf("envelope = %+v", ev)
	}
	if ev.Data.Attempt != 2 || !ev.Data.StartedAt.Equal(fixedNow) {
		t.Fatalf("data = %+v", ev.Data)
	}
	if zero := NewProcessingStarted(core.Job{VideoID: videoID}, fixedNow); zero.Data.Attempt != 1 {
		t.Fatalf("attempt must be at least 1, got %d", zero.Data.Attempt)
	}
	if b := mustJSON(t, NewProcessingStarted(core.Job{VideoID: videoID}, fixedNow)); strings.Contains(string(b), "traceparent") {
		t.Fatal("traceparent must be omitted when unknown")
	}
}

func TestEventIDsAreDeterministic(t *testing.T) {
	job := testJob()
	later := fixedNow.Add(time.Hour)
	failure := &core.ProcessingError{Code: core.ErrInvalidVideo, Message: "x"}

	if NewProcessed(job, core.Result{}, "b", fixedNow).ID != NewProcessed(job, core.Result{FrameCount: 9}, "b", later).ID {
		t.Error("a republished video.processed must keep its id so the inboxes drop it")
	}
	if NewProcessingFailed(job, failure, fixedNow).ID != NewProcessingFailed(job, failure, later).ID {
		t.Error("a republished video.processing-failed must keep its id (one e-mail per video)")
	}
	retry := job
	retry.Attempt = 3
	if NewProcessingStarted(job, fixedNow).ID == NewProcessingStarted(retry, fixedNow).ID {
		t.Error("each attempt has its own processing-started")
	}
	other := job
	other.VideoID = "01936f5e-7f00-7aaa-8bbb-ccccdddd0002"
	if NewProcessed(job, core.Result{}, "b", fixedNow).ID == NewProcessed(other, core.Result{}, "b", fixedNow).ID {
		t.Error("different videos must have different ids")
	}
	if NewProcessed(job, core.Result{}, "b", fixedNow).ID == NewProcessingFailed(job, failure, fixedNow).ID {
		t.Error("different event types must have different ids")
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestNewProcessingFailed_UnknownAttemptIsOmitted(t *testing.T) {
	failure := &core.ProcessingError{Code: core.ErrMaxAttempts, Message: "desistimos"}
	ev := NewProcessingFailed(core.Job{VideoID: videoID, UserID: userID}, failure, fixedNow)
	body, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), `"attempt"`) {
		t.Fatalf("attempt must be omitted when unknown: %s", body)
	}
}
