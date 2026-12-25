package api

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Ken-Kanike/splitproof/internal/kv"
)

// maxBodyPerValue is the most that one value can take up in a request. JSON may
// spell a single byte with six characters, as in \u0001, and a value that the
// store accepts must not fail because of how it was spelled.
const maxBodyPerValue = 6*kv.MaxValueBytes + 1<<10

// written answers a successful write.
type written struct {
	OK bool `json:"ok"`
	// Index is the write's place in the log. It can be compared with the
	// numbers in a server's status.
	Index uint64 `json:"index"`
}

// swap answers a compare-and-swap that was carried out.
type swap struct {
	Swapped bool `json:"swapped"`
	// Current is what the key holds instead of the expected value.
	Current jsontext.Value `json:"current,omitzero"`
}

func (s *server) get(_ http.ResponseWriter, r *http.Request, key string) (any, error) {
	if err := checkKey(r, key); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.Timeout)
	defer cancel()
	v, err := s.Node.Read(ctx, key)
	if err != nil {
		return nil, err
	}
	if !v.Exists {
		return nil, &failure{status: http.StatusNotFound, Code: "not_found", Message: "This key does not exist."}
	}
	return struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}{key, v.Data}, nil
}

func (s *server) put(w http.ResponseWriter, r *http.Request, key string) (any, error) {
	var body struct {
		Value *string `json:"value"`
	}
	if err := decode(w, r, maxBodyPerValue, &body); err != nil {
		return nil, err
	}
	if body.Value == nil {
		return nil, badBody("The field \"value\" must be a string.")
	}
	return s.write(r, kv.Command{Op: kv.OpPut, Key: key, Value: *body.Value})
}

func (s *server) delete(_ http.ResponseWriter, r *http.Request, key string) (any, error) {
	return s.write(r, kv.Command{Op: kv.OpDelete, Key: key})
}

func (s *server) compareAndSwap(w http.ResponseWriter, r *http.Request, key string) (any, error) {
	var body struct {
		// Leaving this out is not the same as null. Null means that the key
		// must not exist, and nobody should get that by accident.
		Expect jsontext.Value `json:"expect"`
		Value  *string        `json:"value"`
	}
	if err := decode(w, r, 2*maxBodyPerValue, &body); err != nil {
		return nil, err
	}
	c := kv.Command{Op: kv.OpCompareAndSwap, Key: key}
	switch body.Expect.Kind() {
	case jsontext.KindNull:
	case jsontext.KindString:
		c.Expect.Exists = true
		if err := json.Unmarshal(body.Expect, &c.Expect.Data); err != nil {
			return nil, err // cannot happen: the body as a whole was valid
		}
	default:
		return nil, badBody("The field \"expect\" must be a string, or null if the key must not exist.")
	}
	if body.Value == nil {
		return nil, badBody("The field \"value\" must be a string.")
	}
	c.Value = *body.Value
	return s.write(r, c)
}

func (s *server) openSession(_ http.ResponseWriter, r *http.Request, _ string) (any, error) {
	result, _, err := s.propose(r, kv.Command{Op: kv.OpOpenSession})
	if err != nil {
		return nil, err
	}
	return struct {
		Session uint64 `json:"session"`
	}{result.Session}, nil
}

// write carries out a command on a key.
func (s *server) write(r *http.Request, c kv.Command) (any, error) {
	if err := checkKey(r, c.Key); err != nil {
		return nil, err
	}
	if len(c.Value) > kv.MaxValueBytes || len(c.Expect.Data) > kv.MaxValueBytes {
		return nil, tooLarge(fmt.Sprintf("A value may have at most %d bytes.", kv.MaxValueBytes))
	}
	var err error
	if c.Session, c.Seq, err = sessionOf(r); err != nil {
		return nil, err
	}
	result, index, err := s.propose(r, c)
	if err != nil {
		return nil, err
	}
	switch result.Status {
	case kv.OK:
		if c.Op == kv.OpCompareAndSwap {
			return swap{Swapped: true}, nil
		}
		return written{true, index}, nil
	case kv.Mismatch:
		current := jsontext.Value("null")
		if result.Current.Exists {
			if current, err = json.Marshal(result.Current.Data); err != nil {
				return nil, err
			}
		}
		return swap{Current: current}, nil
	case kv.SessionExpired:
		return nil, &failure{status: http.StatusGone, Code: "session_expired",
			Message: "The servers do not know this session, so they did not apply this write now. If it was sent before, an earlier copy may have been applied."}
	case kv.Superseded:
		return nil, &failure{status: http.StatusConflict, Code: "superseded",
			Message: "This session has already moved on to a later write, so this one was not applied now. If it was sent before, an earlier copy may have been applied."}
	}
	return nil, fmt.Errorf("a write ended with status %q", result.Status)
}

func (s *server) propose(r *http.Request, c kv.Command) (kv.Result, uint64, error) {
	ctx, cancel := context.WithTimeout(r.Context(), s.Timeout)
	defer cancel()
	return s.Node.Propose(ctx, c)
}

func checkKey(r *http.Request, key string) error {
	bad := func(message string) error {
		return &failure{status: http.StatusBadRequest, Code: "bad_key", Message: message}
	}
	switch {
	case r.URL.RawQuery != "" || r.URL.ForceQuery:
		// A key with a question mark in it was probably not encoded. Without
		// this check, the part after it would be ignored and another key would
		// be read or written.
		return bad("This path takes no query. A question mark in a key must be written as %3F.")
	case key == "":
		return bad("The key must not be empty.")
	case len(key) > kv.MaxKeyBytes:
		return bad(fmt.Sprintf("A key may have at most %d bytes.", kv.MaxKeyBytes))
	case !utf8.ValidString(key):
		return bad("The key must be valid UTF-8 after percent-decoding.")
	}
	return nil
}

// sessionOf reads the two headers that make a write safe to repeat. Both are
// zero if the write is not in a session.
func sessionOf(r *http.Request) (session, seq uint64, err error) {
	sessions, seqs := r.Header.Values(HeaderSession), r.Header.Values(HeaderSeq)
	if len(sessions) == 0 && len(seqs) == 0 {
		return 0, 0, nil
	}
	if len(sessions) == 1 && len(seqs) == 1 {
		var err1, err2 error
		session, err1 = strconv.ParseUint(sessions[0], 10, 64)
		seq, err2 = strconv.ParseUint(seqs[0], 10, 64)
		if err1 == nil && err2 == nil && session > 0 && seq > 0 {
			return session, seq, nil
		}
	}
	return 0, 0, &failure{status: http.StatusBadRequest, Code: "bad_session",
		Message: "A write in a session needs both headers, " + HeaderSession + " and " + HeaderSeq + ", and each must be a whole number of at least 1."}
}

// decode reads a JSON object. It is strict on purpose: a misspelled field, a
// field that appears twice or text that is not valid UTF-8 is an error here.
// Otherwise the client would believe that something was stored that was not.
func decode(w http.ResponseWriter, r *http.Request, limit int64, into any) error {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	var over *http.MaxBytesError
	if errors.As(err, &over) {
		return tooLarge(fmt.Sprintf("The body may have at most %d bytes.", limit))
	}
	if err != nil {
		return badBody("The body did not arrive completely.")
	}
	if err := json.Unmarshal(b, into, json.RejectUnknownMembers(true)); err != nil {
		// The reason can quote the body, which may be long and need not be
		// valid text.
		reason := err.Error()
		if len(reason) > 300 {
			reason = reason[:300] + "..."
		}
		return badBody("The body is not the JSON object that this request needs: " + strings.ToValidUTF8(reason, "?"))
	}
	return nil
}

func badBody(message string) error {
	return &failure{status: http.StatusBadRequest, Code: "bad_body", Message: message}
}

func tooLarge(message string) error {
	return &failure{status: http.StatusRequestEntityTooLarge, Code: "too_large", Message: message}
}
