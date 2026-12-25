package replica

import (
	"fmt"
	"maps"
	"slices"

	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

// Flush does all outstanding work and returns what has to leave the server.
//
// Everything that the returned messages and responses promise is already on
// disk. If Flush returns an error, the disk can no longer be trusted: the
// server must stop at once and send nothing.
func (r *Replica) Flush() (Output, error) {
	if r.failed != nil {
		return Output{}, r.failed
	}
	var out Output
	for {
		rd := r.raft.Ready()
		if rd.Empty() {
			return out, nil
		}
		if err := r.persist(rd); err != nil {
			return Output{}, r.fail(err)
		}
		out.Messages = append(out.Messages, rd.Messages...)
		if rd.Snapshot != nil {
			if err := r.install(*rd.Snapshot, &out); err != nil {
				return Output{}, r.fail(err)
			}
		}
		for _, e := range rd.Committed {
			r.apply(e, &out)
		}
		for _, id := range rd.Reads {
			out.Responses = append(out.Responses, Response{ID: id, Value: r.machine.Get(r.reads[id])})
			delete(r.reads, id)
		}
		for _, id := range rd.LostReads {
			out.Responses = append(out.Responses, Response{ID: id, Err: ErrNotLeader})
			delete(r.reads, id)
		}
		r.raft.Advance()
		if err := r.maybeSnapshot(); err != nil {
			return Output{}, r.fail(err)
		}
	}
}

func (r *Replica) fail(err error) error {
	r.failed = fmt.Errorf("replica: storage failed: %w", err)
	return r.failed
}

// persist makes a Ready durable. Nothing that depends on it has left yet.
func (r *Replica) persist(rd raft.Ready) error {
	var hs *raft.HardState
	if rd.HardStateChanged {
		hs = &rd.HardState
	}
	if rd.Snapshot != nil {
		return r.persistSnapshot(rd, hs)
	}
	if hs == nil && len(rd.Entries) == 0 {
		return nil
	}
	if err := r.log.Save(hs, rd.Entries); err != nil {
		return err
	}
	r.appended(rd.Entries)
	return nil
}

func (r *Replica) persistSnapshot(rd raft.Ready, hs *raft.HardState) error {
	// The term goes first. Otherwise a crash halfway could leave a snapshot
	// from a term that the log has never heard of.
	if hs != nil {
		if err := r.log.Save(hs, nil); err != nil {
			return err
		}
	}
	s := *rd.Snapshot
	if err := r.snaps.Save(s); err != nil {
		return err
	}
	if err := r.log.Reset(wal.Position{Index: s.Index, Term: s.Term}, rd.HardState, rd.Entries); err != nil {
		return err
	}
	if r.cfg.Hooks.Installed != nil {
		r.cfg.Hooks.Installed(s)
	}
	r.appended(rd.Entries)
	return nil
}

func (r *Replica) appended(es []raft.Entry) {
	if r.cfg.Hooks.Appended != nil && len(es) > 0 {
		r.cfg.Hooks.Appended(es)
	}
}

// install replaces the state with a snapshot from the leader.
func (r *Replica) install(s raft.Snapshot, out *Output) error {
	if err := r.machine.Restore(s.Data); err != nil {
		return err
	}
	// The snapshot shows the state after these entries, but not which entries
	// they were, so nobody here can tell what became of these writes.
	for _, index := range slices.Sorted(maps.Keys(r.writes)) {
		if index > s.Index {
			break
		}
		for _, w := range r.writes[index] {
			out.Responses = append(out.Responses, Response{ID: w.id, Err: ErrUnknown})
		}
		delete(r.writes, index)
	}
	r.appliedBytes, r.snapshotBytes = 0, len(s.Data)
	return nil
}

func (r *Replica) apply(e raft.Entry, out *Output) {
	var result kv.Result
	if e.Type == raft.EntryNormal {
		result = r.machine.Apply(e.Index, e.Data)
	}
	if r.cfg.Hooks.Applied != nil {
		r.cfg.Hooks.Applied(e)
	}
	for _, w := range r.writes[e.Index] {
		resp := Response{ID: w.id, Index: e.Index, Result: result}
		if w.term != e.Term {
			resp = Response{ID: w.id, Err: ErrLost}
		}
		out.Responses = append(out.Responses, resp)
	}
	delete(r.writes, e.Index)
	r.appliedBytes += len(e.Data)
}

// maybeSnapshot saves the state and trims the log once enough has been applied.
func (r *Replica) maybeSnapshot() error {
	st := r.raft.Status()
	if st.Applied-st.Snapshot < uint64(r.cfg.SnapshotEvery) && !r.tooManyBytes() {
		return nil
	}
	s := r.raft.SnapshotAt(r.machine.Snapshot())
	if err := r.snaps.Save(s); err != nil {
		return err
	}
	// Only now that the snapshot is durable may the log forget those entries.
	at := wal.Position{Index: s.Index, Term: s.Term}
	if err := r.log.Reset(at, r.raft.HardState(), r.raft.EntriesAfter(s.Index)); err != nil {
		return err
	}
	r.raft.Compact(s, r.entriesToKeep(s.Index))
	r.appliedBytes, r.snapshotBytes = 0, len(s.Data)
	if r.cfg.Hooks.Snapshot != nil {
		r.cfg.Hooks.Snapshot(s)
	}
	return nil
}

// tooManyBytes reports whether the applied entries take up so much memory that
// they should go. A snapshot writes the whole state, so with a large state the
// limit grows along with it. Otherwise most of what the disk does would be
// snapshots.
func (r *Replica) tooManyBytes() bool {
	limit := r.cfg.SnapshotBytes
	return limit > 0 && r.appliedBytes >= max(limit, r.snapshotBytes)
}

// entriesToKeep returns how many of the entries up to index should stay in
// memory after a snapshot.
func (r *Replica) entriesToKeep(index uint64) int {
	keep := uint64(r.cfg.KeepEntries)
	if r.cfg.SnapshotBytes == 0 {
		return int(keep)
	}
	entries := r.raft.EntriesAfter(index - min(index, keep))
	n, bytes := 0, 0
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].Index > index {
			continue // not applied yet, so it stays in any case
		}
		if bytes += len(entries[i].Data); bytes > r.cfg.SnapshotBytes {
			break
		}
		n++
	}
	return n
}
