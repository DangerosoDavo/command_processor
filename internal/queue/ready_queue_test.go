package queue

import "testing"

func TestReadyQueueEnqueueDequeue(t *testing.T) {
	rq := NewReadyQueue()
	rq.Enqueue("u1")
	rq.Enqueue("u2")

	if rq.Len() != 2 {
		t.Fatalf("expected len 2, got %d", rq.Len())
	}

	user, ok := rq.Dequeue()
	if !ok || user != "u1" {
		t.Fatalf("expected u1, got %s", user)
	}

	user, ok = rq.Dequeue()
	if !ok || user != "u2" {
		t.Fatalf("expected u2, got %s", user)
	}

	if _, ok := rq.Dequeue(); ok {
		t.Fatal("expected empty queue")
	}
}

func TestReadyQueueNoDuplicates(t *testing.T) {
	rq := NewReadyQueue()
	rq.Enqueue("u1")
	rq.Enqueue("u1")

	if rq.Len() != 1 {
		t.Fatalf("expected len 1, got %d", rq.Len())
	}
}

func TestReadyQueueRemove(t *testing.T) {
	rq := NewReadyQueue()
	rq.Enqueue("u1")
	rq.Enqueue("u2")

	rq.Remove("u1")
	if rq.Len() != 1 {
		t.Fatalf("expected len 1 after removal, got %d", rq.Len())
	}

	user, ok := rq.Dequeue()
	if !ok || user != "u2" {
		t.Fatalf("expected u2, got %s", user)
	}
}
