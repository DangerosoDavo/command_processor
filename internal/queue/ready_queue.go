package queue

import "container/list"

// ReadyQueue tracks users ready for scheduling with fairness.
type ReadyQueue struct {
	order *list.List
	set   map[string]*list.Element
}

// NewReadyQueue creates an empty ready queue.
func NewReadyQueue() *ReadyQueue {
	return &ReadyQueue{
		order: list.New(),
		set:   make(map[string]*list.Element),
	}
}

// Enqueue adds a user if not already present.
func (rq *ReadyQueue) Enqueue(userID string) {
	if _, exists := rq.set[userID]; exists {
		return
	}
	elem := rq.order.PushBack(userID)
	rq.set[userID] = elem
}

// Dequeue removes and returns the next userID.
func (rq *ReadyQueue) Dequeue() (string, bool) {
	elem := rq.order.Front()
	if elem == nil {
		return "", false
	}
	userID := elem.Value.(string)
	rq.order.Remove(elem)
	delete(rq.set, userID)
	return userID, true
}

// Remove deletes a user from the queue.
func (rq *ReadyQueue) Remove(userID string) {
	elem, ok := rq.set[userID]
	if !ok {
		return
	}
	rq.order.Remove(elem)
	delete(rq.set, userID)
}

// Len returns number of enqueued users.
func (rq *ReadyQueue) Len() int {
	return len(rq.set)
}
