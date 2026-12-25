//go:build js && wasm

// Command wasm connects the interactive cluster to the web page. It exports an
// object named splitproof whose functions take and return JSON text.
package main

import (
	"encoding/json"
	"fmt"
	"syscall/js"

	"github.com/Ken-Kanike/splitproof/internal/live"
)

var cluster = live.New(0)

func main() {
	js.Global().Set("splitproof", map[string]any{
		"create":  export(create),
		"load":    export(load),
		"advance": export(advance),
		"step":    export(step),
		"act":     export(act),
		"share":   export(share),
		"state":   export(func(string, float64) (any, error) { return cluster.State(), nil }),
	})
	js.Global().Call("dispatchEvent", js.Global().Get("Event").New("splitproof-ready"))
	select {} // the functions above need the program to stay alive
}

func create(text string, _ float64) (any, error) {
	var options struct {
		Seed  uint32 `json:"seed"`
		Bug   string `json:"bug"`
		Fixed bool   `json:"fixed"`
	}
	if err := json.Unmarshal([]byte(text), &options); err != nil {
		return nil, err
	}
	if options.Bug == "" {
		cluster = live.New(options.Seed)
		return done{OK: true}, nil
	}
	c, err := live.NewTrial(options.Seed, options.Bug, options.Fixed)
	if err != nil {
		return nil, err
	}
	cluster = c
	return done{OK: true}, nil
}

func load(text string, _ float64) (any, error) {
	c, err := live.Load(text)
	if err != nil {
		return nil, err
	}
	cluster = c
	return done{OK: true, End: c.State().Replay.End}, nil
}

func advance(_ string, ms float64) (any, error) {
	cluster.Advance(ms)
	return done{OK: true}, nil
}

func step(string, float64) (any, error) {
	return struct {
		Text string `json:"text"`
	}{cluster.Step()}, nil
}

func act(text string, _ float64) (any, error) {
	var a live.Action
	if err := json.Unmarshal([]byte(text), &a); err != nil {
		return nil, err
	}
	if err := cluster.Act(a); err != nil {
		return nil, err
	}
	return done{OK: true}, nil
}

func share(string, float64) (any, error) {
	text, err := cluster.Share()
	if err != nil {
		return nil, err
	}
	return struct {
		Replay string `json:"replay"`
	}{text}, nil
}

type done struct {
	OK  bool    `json:"ok"`
	End float64 `json:"end,omitempty"`
}

// export wraps a function for JavaScript. Its argument arrives as text or as a
// number, whichever the caller passed. An error or a panic comes back as
// {"error": "..."}, because a panic that reached the browser would stop the
// whole program.
func export(f func(text string, number float64) (any, error)) js.Func {
	return js.FuncOf(func(_ js.Value, args []js.Value) (result any) {
		defer func() {
			if p := recover(); p != nil {
				result = failure(fmt.Sprint("internal error: ", p))
			}
		}()
		var text string
		var number float64
		if len(args) > 0 {
			switch args[0].Type() {
			case js.TypeString:
				text = args[0].String()
			case js.TypeNumber:
				number = args[0].Float()
			}
		}
		value, err := f(text, number)
		if err != nil {
			return failure(err.Error())
		}
		out, err := json.Marshal(value)
		if err != nil {
			return failure(err.Error())
		}
		return string(out)
	})
}

func failure(text string) string {
	out, err := json.Marshal(map[string]string{"error": text})
	if err != nil {
		return `{"error":"unknown"}`
	}
	return string(out)
}
