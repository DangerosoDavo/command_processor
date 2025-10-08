package limiter

import (
	"testing"
	"time"
)

func TestTokenBucketAllow(t *testing.T) {
	bucket := NewTokenBucket(10, 1)

	if !bucket.Allow() {
		t.Fatal("expected first allow true")
	}

	if bucket.Allow() {
		t.Fatal("expected second allow false due to empty bucket")
	}

	time.Sleep(120 * time.Millisecond)

	if !bucket.Allow() {
		t.Fatal("expected allow after refill")
	}
}
