package queue

import (
	"errors"
	"sync"

	"commandcore/command"
)

// ErrQueueClosed indicates the queue is closed for new commands.
var ErrQueueClosed = errors.New("queue closed")

// Entry represents a queued command and its verification metadata.
type Entry struct {
	Command      command.ValidatedCommand
	Verification command.VerificationResult
}

// UserQueue holds validated commands for a single user.
type UserQueue struct {
	mu       sync.Mutex
	cond     *sync.Cond
	buffer   []Entry
	head     int
	tail     int
	size     int
	capacity int
	closed   bool
}

// NewUserQueue creates a bounded queue.
func NewUserQueue(capacity int) *UserQueue {
	if capacity <= 0 {
		panic("capacity must be > 0")
	}
	q := &UserQueue{
		buffer:   make([]Entry, capacity),
		capacity: capacity,
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Push appends a command to the queue, returning false when full.
func (q *UserQueue) Push(entry Entry) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return false, ErrQueueClosed
	}
	if q.size == q.capacity {
		return false, ErrFull
	}

	wasEmpty := q.size == 0

	q.buffer[q.tail] = entry
	q.tail = (q.tail + 1) % q.capacity
	q.size++
	q.cond.Signal()
	return wasEmpty, nil
}

// Pop removes and returns the next command. Blocks when empty.
func (q *UserQueue) Pop() (Entry, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for q.size == 0 && !q.closed {
		q.cond.Wait()
	}

	if q.size == 0 {
		return Entry{}, false
	}

	cmd := q.buffer[q.head]
	q.buffer[q.head] = Entry{}
	q.head = (q.head + 1) % q.capacity
	q.size--
	return cmd, true
}

// TryPop attempts a non-blocking pop.
func (q *UserQueue) TryPop() (Entry, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.size == 0 {
		return Entry{}, false
	}

	cmd := q.buffer[q.head]
	q.buffer[q.head] = Entry{}
	q.head = (q.head + 1) % q.capacity
	q.size--
	return cmd, true
}

// Peek returns the next command without removing it.
func (q *UserQueue) Peek() (Entry, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.size == 0 {
		return Entry{}, false
	}

	cmd := q.buffer[q.head]
	return cmd, true
}

// Len returns items in the queue.
func (q *UserQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.size
}

// Close stops acceptance of new commands and wakes waiters.
func (q *UserQueue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	q.cond.Broadcast()
}

// ErrFull indicates the queue is at capacity.
var ErrFull = errors.New("queue full")
