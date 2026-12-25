package node

import (
	"sync"

	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// An inbox takes in more than one turn can handle, so that a node which was
// held up by its disk finds what it needs. It is still small enough that a node
// whose disk hangs does not run out of memory.
const (
	maxInboxMessages = 4096
	maxInboxBytes    = 2 * maxTurnBytes
)

// inbox holds the messages from other servers that the node has not read yet.
type inbox struct {
	mu       sync.Mutex
	messages []raft.Message
	bytes    int
	wake     chan struct{} // holds a token if there may be something to take
}

// push adds messages and returns how many of them had no room. It is the new
// ones that go: they build on the ones that are waiting. A message that is
// larger than the whole inbox is accepted if it is the only one, or a large
// snapshot could never arrive.
func (b *inbox) push(messages []raft.Message) (dropped int) {
	b.mu.Lock()
	for i, m := range messages {
		size := m.Size()
		if n := len(b.messages); n >= maxInboxMessages || n > 0 && b.bytes+size > maxInboxBytes {
			dropped = len(messages) - i
			break
		}
		b.messages = append(b.messages, m)
		b.bytes += size
	}
	b.mu.Unlock()
	b.signal()
	return dropped
}

// take removes the messages for one turn: as many as fit into limit bytes, but
// at least one if there are any.
func (b *inbox) take(limit int) []raft.Message {
	b.mu.Lock()
	n, size := 0, 0
	for n < len(b.messages) {
		s := b.messages[n].Size()
		if n > 0 && size+s > limit {
			break
		}
		size += s
		n++
	}
	batch := b.messages[:n:n]
	b.messages = b.messages[n:]
	b.bytes -= size
	more := len(b.messages) > 0
	if !more {
		b.messages = nil
	}
	b.mu.Unlock()
	if more {
		b.signal()
	}
	return batch
}

func (b *inbox) signal() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}
