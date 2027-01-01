//go:build js && wasm

package main

import (
	"encoding/json"
	"io"
	"strings"
	"syscall/js"
)

func failure(message string) string {
	body, _ := json.Marshal(map[string]string{"error": message})
	return string(body)
}

func browserCompare(_ js.Value, args []js.Value) any {
	if len(args) != 1 || args[0].Type() != js.TypeString {
		return failure("Expected one JSON configuration.")
	}
	raw := args[0].String()
	if len(raw) > 8192 {
		return failure("Request too large.")
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var cfg experiment
	if err := decoder.Decode(&cfg); err != nil {
		return failure("Invalid JSON or unsupported fields.")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return failure("Only one JSON object is allowed.")
	}
	result, err := compare(cfg)
	if err != nil {
		return failure(err.Error())
	}
	body, err := json.Marshal(result)
	if err != nil {
		return failure("Could not encode results.")
	}
	return string(body)
}

func main() {
	fn := js.FuncOf(browserCompare)
	js.Global().Set("fairlaneCompare", fn)
	js.Global().Call("fairlaneReady")
	select {}
}
