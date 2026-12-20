package core

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

var fastRetries = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}

func TestProcess_TransientFailuresAreRetriedPerOperation(t *testing.T) {
	for _, op := range []string{"stat", "download", "upload", "started", "processed"} {
		t.Run(op, func(t *testing.T) {
			f := newFixture(t)
			f.limits.RetryDelays = fastRetries
			f.storage.flaky[op] = 2
			f.publisher.flaky = map[string]int{op: 2}

			if err := f.service().Process(context.Background(), validJob()); err != nil {
				t.Fatalf("Process() error = %v, want success after 2 retries", err)
			}
			assertEvents(t, f.publisher.events, "started", "processed")
			if n := f.storage.calls[op] + f.publisher.calls[op]; n != 3 {
				t.Errorf("%s called %d times, want 3", op, n)
			}
			// Per operation: a failing upload or publish does not run ffmpeg again.
			if f.extractor.runs != 1 {
				t.Errorf("extractor ran %d times, want 1", f.extractor.runs)
			}
			assertWorkDirEmpty(t, f.workDir)
		})
	}
}

func TestProcess_RetriesExhaustedIsTransient(t *testing.T) {
	f := newFixture(t)
	f.limits.RetryDelays = fastRetries
	f.storage.flaky["upload"] = 100

	err := f.service().Process(context.Background(), validJob())

	if !errors.Is(err, errFlaky) {
		t.Fatalf("Process() error = %v, want the storage error (reject → DLQ)", err)
	}
	if n := f.storage.calls["upload"]; n != len(fastRetries)+1 {
		t.Fatalf("upload called %d times, want %d", n, len(fastRetries)+1)
	}
	assertEvents(t, f.publisher.events, "started")
	assertWorkDirEmpty(t, f.workDir)
}

func TestProcess_NotRetried(t *testing.T) {
	t.Run("missing source is permanent", func(t *testing.T) {
		f := newFixture(t)
		f.limits.RetryDelays = fastRetries
		f.storage.downloadErr = fmt.Errorf("%w: uploads/x", ErrObjectNotFound)

		if err := f.service().Process(context.Background(), validJob()); err != nil {
			t.Fatal(err)
		}
		if n := f.storage.calls["download"]; n != 1 {
			t.Fatalf("download called %d times, want 1", n)
		}
		if len(f.publisher.failures) != 1 || f.publisher.failures[0].Code != ErrInvalidVideo {
			t.Fatalf("failures = %v", f.publisher.failures)
		}
	})

	t.Run("ffmpeg infrastructure failure goes to the DLQ at once", func(t *testing.T) {
		f := newFixture(t)
		f.limits.RetryDelays = fastRetries
		f.extractor.err = fmt.Errorf("%w: signal: killed", ErrInfrastructure)

		if err := f.service().Process(context.Background(), validJob()); !errors.Is(err, ErrInfrastructure) {
			t.Fatalf("Process() error = %v", err)
		}
		if f.extractor.runs != 1 {
			t.Fatalf("extractor ran %d times, want 1", f.extractor.runs)
		}
	})
}

func TestProcess_CancellationStopsTheRetryWait(t *testing.T) {
	f := newFixture(t)
	f.limits.RetryDelays = []time.Duration{time.Hour}
	f.storage.flaky["stat"] = 1
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := f.service().Process(ctx, validJob())

	if err == nil || time.Since(start) > 5*time.Second {
		t.Fatalf("Process() = %v after %v, want an error right after the cancellation", err, time.Since(start))
	}
	if n := f.storage.calls["stat"]; n != 1 {
		t.Fatalf("stat called %d times, want 1", n)
	}
}

func TestGiveUp(t *testing.T) {
	t.Run("without a result reports MAX_ATTEMPTS_EXCEEDED", func(t *testing.T) {
		f := newFixture(t)

		if err := f.service().GiveUp(context.Background(), validJob()); err != nil {
			t.Fatal(err)
		}
		assertEvents(t, f.publisher.events, "failed")
		if got := f.publisher.failures[0]; got.Code != ErrMaxAttempts || got.Message == "" {
			t.Fatalf("failure = %+v", got)
		}
		if f.storage.calls["download"] != 0 || f.extractor.runs != 0 {
			t.Fatal("GiveUp must not process the video")
		}
	})

	t.Run("with a result in storage reports processed", func(t *testing.T) {
		f := newFixture(t)
		f.storage.existing[ResultKey(userID, videoID)] = ObjectInfo{SizeBytes: 42, Metadata: map[string]string{MetaFrameCount: "7"}}

		if err := f.service().GiveUp(context.Background(), validJob()); err != nil {
			t.Fatal(err)
		}
		assertEvents(t, f.publisher.events, "processed")
		if r := f.publisher.processed[0]; r.FrameCount != 7 || !r.Reused {
			t.Fatalf("result = %+v", r)
		}
	})

	t.Run("retries the publish and then fails transiently", func(t *testing.T) {
		f := newFixture(t)
		f.limits.RetryDelays = fastRetries
		f.publisher.flaky = map[string]int{"failed": 100}

		if err := f.service().GiveUp(context.Background(), validJob()); !errors.Is(err, errFlaky) {
			t.Fatalf("GiveUp() error = %v", err)
		}
		if n := f.publisher.calls["failed"]; n != len(fastRetries)+1 {
			t.Fatalf("publish called %d times, want %d", n, len(fastRetries)+1)
		}
	})

	t.Run("malformed job", func(t *testing.T) {
		f := newFixture(t)
		job := validJob()
		job.UserID = "../x"
		if err := f.service().GiveUp(context.Background(), job); !errors.Is(err, ErrMalformedJob) {
			t.Fatalf("GiveUp() error = %v", err)
		}
	})
}

func TestJitterStaysWithin20Percent(t *testing.T) {
	for range 1000 {
		if d := jitter(10 * time.Second); d < 8*time.Second || d > 12*time.Second {
			t.Fatalf("jitter = %v", d)
		}
	}
}
