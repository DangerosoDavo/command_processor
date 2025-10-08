package queue

import (
	"testing"
	"time"

	"commandcore/command"
)

func TestUserQueuePushPop(t *testing.T) {
	q := NewUserQueue(2)

	entry := Entry{
		Command: command.ValidatedCommand{Request: command.Request{CommandType: "test"}},
	}

	wasEmpty, err := q.Push(entry)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	if !wasEmpty {
		t.Fatal("expected queue to report wasEmpty=true on first push")
	}

	got, ok := q.Pop()
	if !ok {
		t.Fatal("expected pop success")
	}
	if got.Command.Request.CommandType != "test" {
		t.Fatalf("unexpected command %v", got)
	}
}

func TestUserQueueFull(t *testing.T) {
	q := NewUserQueue(1)
	if _, err := q.Push(Entry{}); err != nil {
		t.Fatalf("push: %v", err)
	}
	if _, err := q.Push(Entry{}); err != ErrFull {
		t.Fatalf("expected ErrFull, got %v", err)
	}
}

func TestUserQueueClose(t *testing.T) {
	q := NewUserQueue(1)
	done := make(chan struct{})

	go func() {
		defer close(done)
		_, ok := q.Pop()
		if ok {
			t.Error("expected pop to fail after close")
		}
	}()

	time.Sleep(10 * time.Millisecond)
	q.Close()
	<-done
}

func TestUserQueuePeek(t *testing.T) {
	q := NewUserQueue(2)
	entry := Entry{Command: command.ValidatedCommand{Request: command.Request{CommandType: "peek"}}}
	if _, err := q.Push(entry); err != nil {
		t.Fatalf("push: %v", err)
	}

	peeked, ok := q.Peek()
	if !ok {
		t.Fatal("expected peek success")
	}
	if peeked.Command.Request.CommandType != "peek" {
		t.Fatalf("unexpected peek result %v", peeked)
	}

	got, ok := q.Pop()
	if !ok {
		t.Fatal("expected pop success after peek")
	}
	if got.Command.Request.CommandType != "peek" {
		t.Fatalf("unexpected command after peek %v", got)
	}
}
