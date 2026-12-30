package node

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
)

// answerFields is the complete list of top-level fields of an engine's
// answer that a group member is sent. Engines add fields of their own:
// llama-server reports "timings" with "cache_n", the number of prompt
// tokens it had already computed for an earlier request, whoever made it.
// So the answer is rebuilt from this list, like a request from peerFields.
var answerFields = map[string]bool{
	"id": true, "object": true, "created": true, "model": true, "system_fingerprint": true,
	"choices": true, "usage": true, "data": true, "error": true,
}

// usageFields are the token counts a member is sent. Anything else in
// "usage" is dropped ("prompt_tokens_details.cached_tokens" says the same
// as "cache_n").
var usageFields = []string{"prompt_tokens", "completion_tokens", "total_tokens"}

// maxPeerAnswerHold bounds what of an answer is held before it is sent on:
// a whole answer that is not streamed, or one line of a stream.
const maxPeerAnswerHold = 32 << 20

var errPeerAnswer = errors.New("the engine's answer could not be checked")

// peerAnswer rewrites an engine's answer on its way to a group member.
// The serving node's own accounting reads the answer before this.
type peerAnswer struct {
	stream bool
	hold   []byte
}

func newPeerAnswer(contentType string) *peerAnswer {
	return &peerAnswer{stream: strings.HasPrefix(contentType, "text/event-stream")}
}

// Write takes the next bytes of the engine's answer and returns what can
// be sent now: the complete lines of a stream, nothing of a whole answer.
func (a *peerAnswer) Write(p []byte) ([]byte, error) {
	if len(a.hold)+len(p) > maxPeerAnswerHold {
		return nil, errPeerAnswer
	}
	a.hold = append(a.hold, p...)
	if !a.stream {
		return nil, nil
	}
	var out []byte
	for {
		i := bytes.IndexByte(a.hold, '\n')
		if i < 0 {
			break
		}
		line, err := cleanAnswerLine(a.hold[:i])
		if err != nil {
			return nil, err
		}
		out = append(append(out, line...), '\n')
		a.hold = a.hold[i+1:]
	}
	return out, nil
}

// End returns what is left when the engine's answer has ended.
func (a *peerAnswer) End() ([]byte, error) {
	rest := a.hold
	a.hold = nil
	if a.stream {
		if len(rest) == 0 {
			return nil, nil
		}
		return cleanAnswerLine(rest)
	}
	return cleanAnswer(rest)
}

// cleanAnswerLine rewrites one line of a stream: the JSON object of a
// "data:" line. Other lines ("data: [DONE]", empty lines) stay as they are.
func cleanAnswerLine(line []byte) ([]byte, error) {
	t := bytes.TrimSpace(line)
	if !bytes.HasPrefix(t, []byte("data:")) {
		return line, nil
	}
	data := bytes.TrimSpace(t[5:])
	if len(data) == 0 || data[0] != '{' {
		return line, nil
	}
	clean, err := cleanAnswer(data)
	if err != nil {
		return nil, err
	}
	return append([]byte("data: "), clean...), nil
}

// cleanAnswer rebuilds one JSON object of an answer from answerFields and
// its usage block from usageFields.
func cleanAnswer(obj []byte) ([]byte, error) {
	var in map[string]json.RawMessage
	if json.Unmarshal(obj, &in) != nil {
		return nil, errPeerAnswer
	}
	out := map[string]json.RawMessage{}
	for k, v := range in {
		if answerFields[k] {
			out[k] = v
		}
	}
	if raw, ok := out["usage"]; ok && string(raw) != "null" {
		var usage map[string]json.RawMessage
		if json.Unmarshal(raw, &usage) != nil {
			return nil, errPeerAnswer
		}
		kept := map[string]json.RawMessage{}
		for _, k := range usageFields {
			if v, ok := usage[k]; ok {
				kept[k] = v
			}
		}
		out["usage"], _ = json.Marshal(kept)
	}
	return json.Marshal(out)
}
