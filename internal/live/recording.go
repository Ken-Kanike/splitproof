package live

import (
	"encoding/base64"
	"encoding/binary"
	"hash/crc32"
	"slices"

	"github.com/Ken-Kanike/splitproof/internal/sim"
	"github.com/Ken-Kanike/splitproof/internal/wire"
)

// A recording is all it takes to repeat a run: the seed, what the visitor did
// and when, and the hash of what came out. Everything else follows from the
// seed.
type recording struct {
	seed    uint32
	trial   trial
	actions []timedAction
	end     sim.Time
	hash    uint32
}

type timedAction struct {
	at     sim.Time
	action Action
}

// Limits on a recording. A link comes from somebody else, so nothing in it may
// make the page freeze or run out of memory.
const (
	maxActions = 2000
	maxLength  = 60 * 60 * sim.Second
	maxText    = 1000 // bytes of a key or a value
)

// recordingVersion changes whenever the same recording would no longer give
// the same run in a way that makes old links useless.
const recordingVersion = 1

// trialVersion marks a recording of a trial. The number of the bug follows,
// plus fixedMark if the code was correct. Ordinary links keep the older form.
const (
	trialVersion = 2
	fixedMark    = 0x80
)

// verbs numbers the kinds of actions. The order is part of the format.
var verbs = []string{"", "crash", "restart", "partition", "heal", "put", "get", "delete", "traffic", "loss", "delay", "chaos", "calm"}

func (r *recording) add(at sim.Time, a Action) {
	r.actions = append(r.actions, timedAction{at, a})
}

func (r *recording) check() error {
	if len(r.actions) > maxActions || r.end > maxLength {
		return refusal("The run is too long.")
	}
	last := sim.Time(0)
	for _, a := range r.actions {
		if a.at < last || a.at > r.end {
			return refusal("The actions are out of order.")
		}
		last = a.at
		if err := a.action.validate(); err != nil {
			return err
		}
	}
	return nil
}

// encode packs the recording into letters that need no escaping in a link.
func (r *recording) encode() string {
	b := []byte{recordingVersion}
	if r.trial.bug != sim.NoBug {
		mark := byte(r.trial.bug)
		if r.trial.fixed {
			mark |= fixedMark
		}
		b = []byte{trialVersion, mark}
	}
	b = binary.LittleEndian.AppendUint32(b, r.seed)
	b = binary.LittleEndian.AppendUint32(b, r.hash)
	b = binary.AppendUvarint(b, uint64(r.end))
	b = binary.AppendUvarint(b, uint64(len(r.actions)))
	last := sim.Time(0)
	for _, t := range r.actions {
		a := t.action
		b = binary.AppendUvarint(b, uint64(t.at-last))
		last = t.at
		b = append(b, byte(slices.Index(verbs, a.Type)))
		switch a.Type {
		case "crash", "restart":
			b = append(b, byte(a.Node))
		case "partition":
			var mask byte
			for _, id := range a.Side {
				mask |= 1 << id
			}
			b = append(b, mask)
		case "put":
			b = wire.AppendBytes(b, a.Key)
			b = wire.AppendBytes(b, a.Value)
		case "get", "delete":
			b = wire.AppendBytes(b, a.Key)
		case "traffic":
			on := byte(0)
			if a.On {
				on = 1
			}
			b = append(b, on)
		case "loss":
			b = append(b, byte(a.Percent))
		case "delay":
			b = binary.AppendUvarint(b, uint64(a.Ms))
		}
	}
	// The checksum tells a link that was cut short from one that is whole.
	b = binary.LittleEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeRecording(text string) (recording, error) {
	damaged := refusal("This link is damaged or cut short.")
	b, err := base64.RawURLEncoding.DecodeString(text)
	if err != nil || len(b) < 4 {
		return recording{}, damaged
	}
	body, sum := b[:len(b)-4], b[len(b)-4:]
	if crc32.ChecksumIEEE(body) != binary.LittleEndian.Uint32(sum) {
		return recording{}, damaged
	}
	rd := wire.NewReader(body)
	var tr trial
	switch rd.Byte() {
	case recordingVersion:
	case trialVersion:
		mark := rd.Byte()
		tr = trial{bug: sim.Bug(mark &^ fixedMark), fixed: mark&fixedMark != 0}
		if !slices.Contains(Breakable, tr.bug) {
			return recording{}, damaged
		}
	default:
		return recording{}, refusal("This link was made by another version of the page.")
	}
	fixed := func() uint32 {
		return uint32(rd.Byte()) | uint32(rd.Byte())<<8 | uint32(rd.Byte())<<16 | uint32(rd.Byte())<<24
	}
	r := recording{trial: tr, seed: fixed(), hash: fixed(), end: sim.Time(rd.Uvarint())}
	at := sim.Time(0)
	for range rd.Count(2) {
		at += sim.Time(rd.Uvarint())
		verb := int(rd.Byte())
		if verb == 0 || verb >= len(verbs) || at < 0 {
			return recording{}, damaged
		}
		a := Action{Type: verbs[verb]}
		switch a.Type {
		case "crash", "restart":
			a.Node = int(rd.Byte())
		case "partition":
			mask := rd.Byte()
			for id := range 8 {
				if mask&(1<<id) != 0 {
					a.Side = append(a.Side, id)
				}
			}
		case "put":
			a.Key, a.Value = rd.String(), rd.String()
		case "get", "delete":
			a.Key = rd.String()
		case "traffic":
			a.On = rd.Byte() != 0
		case "loss":
			a.Percent = int(rd.Byte())
		case "delay":
			a.Ms = int(rd.Uvarint())
		}
		r.add(at, a)
	}
	rd.End()
	if rd.Err() != nil || r.end < 0 {
		return recording{}, damaged
	}
	if err := r.check(); err != nil {
		return recording{}, err
	}
	return r, nil
}
