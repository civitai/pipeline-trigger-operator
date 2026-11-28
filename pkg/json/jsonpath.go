package json

import (
	"errors"

	"github.com/spyzhov/ajson"
)

// EvalExpr / Exists previously used ajson.Must, which PANICS on invalid or
// empty JSON. An empty Details string (a not-Ready source) therefore crashed the
// whole reconcile — and, unrecovered, the entire operator. Return the unmarshal
// error instead so callers can handle a not-ready/malformed source gracefully.
func EvalExpr(json string, expr string) (string, error) {
	root, err := ajson.Unmarshal([]byte(json))
	if err != nil {
		return "", err
	}
	result, err := ajson.Eval(root, expr)
	if err != nil {
		return "", err
	}
	return result.String(), nil
}

func Exists(json string, expr string) (bool, error) {
	root, err := ajson.Unmarshal([]byte(json))
	if err != nil {
		return false, err
	}
	result, err := ajson.Eval(root, expr)
	if err != nil {
		return false, err
	}
	if isNullResult(result) {
		return false, errors.New("Expression " + expr + " evaluates to null.")
	}
	return true, nil
}

// isNullResult reports whether an ajson.Eval result carries no value. It checks
// the node TYPE, never the rendered text: the old strings.Contains(..., "null")
// rejected any real value whose JSON text merely contained "null" (a PR head
// branch like "zach/probe-1134-n2-null-closed-at"), so no PipelineRun was
// created for it.
//
// ajson.Eval returns a Null node for a path that matches nothing, the matched
// node for a single match, and an Array node wrapping every match for a
// multi-match. So: nil or Null -> no value; an Array with no elements, or whose
// elements are all Null -> no value; anything else (any string, number, bool,
// object, or an array with at least one non-null element) -> a value.
func isNullResult(result *ajson.Node) bool {
	if result == nil || result.IsNull() {
		return true
	}
	if result.IsArray() {
		for _, element := range result.MustArray() {
			if element != nil && !element.IsNull() {
				return false
			}
		}
		return true
	}
	return false
}
