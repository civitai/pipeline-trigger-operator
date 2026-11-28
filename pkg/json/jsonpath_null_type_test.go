package json

import "testing"

// Exists must decide "no value" from the TYPE of the ajson.Eval result, not
// from whether its rendered JSON text contains the substring "null". The old
// strings.Contains check rejected the real PR head branch
// "zach/probe-1134-n2-null-closed-at", so no PipelineRun was created for it.

// prDetails mirrors a pullrequest-operator branch Details document: the fields
// a PipelineTrigger reads ($.number, $.head.sha, $.head.ref, $.head.label),
// plus an explicit JSON null.
const prDetails = `{
	"number": 1134,
	"head": {
		"label": "civitai:a/n2-null-x",
		"ref": "a/n2-null-x",
		"sha": "3f9c2a7be41d06c58e2f1a9b7d4e60c13a5b8f02"
	},
	"closed_at": null
}`

func TestExistsAcceptsStringContainingNull(t *testing.T) {
	for _, expr := range []string{"$.head.ref", "$.head.label"} {
		ok, err := Exists(prDetails, expr)
		if err != nil {
			t.Fatalf("Exists(%s) on a value containing \"null\" returned error: %v", expr, err)
		}
		if !ok {
			t.Fatalf("Exists(%s) on a value containing \"null\" = false, want true", expr)
		}
	}
}

func TestExistsAcceptsShaAndInteger(t *testing.T) {
	for _, expr := range []string{"$.head.sha", "$.number"} {
		ok, err := Exists(prDetails, expr)
		if err != nil {
			t.Fatalf("Exists(%s) returned error: %v", expr, err)
		}
		if !ok {
			t.Fatalf("Exists(%s) = false, want true", expr)
		}
	}
}

func TestExistsRejectsMissingPath(t *testing.T) {
	ok, err := Exists(prDetails, "$.head.missing")
	if ok {
		t.Fatalf("Exists on a missing path = true, want false")
	}
	if err == nil || err.Error() != "Expression $.head.missing evaluates to null." {
		t.Fatalf("Exists on a missing path: err = %v, want \"Expression $.head.missing evaluates to null.\"", err)
	}
}

func TestExistsRejectsExplicitNull(t *testing.T) {
	ok, err := Exists(prDetails, "$.closed_at")
	if ok {
		t.Fatalf("Exists on an explicit JSON null = true, want false")
	}
	if err == nil || err.Error() != "Expression $.closed_at evaluates to null." {
		t.Fatalf("Exists on an explicit JSON null: err = %v, want \"Expression $.closed_at evaluates to null.\"", err)
	}
}

// A JSONPath that matches several nodes evaluates to an Array node.
func TestExistsArrayResults(t *testing.T) {
	cases := []struct {
		name   string
		json   string
		expr   string
		wantOK bool
	}{
		// Multi-match with a real value that contains "null".
		{"multi-match with a non-null element", `{"a":[{"r":"x-null-y"},{"r":null}]}`, "$.a[*].r", true},
		{"multi-match of real values", `{"a":[{"r":"one"},{"r":"two"}]}`, "$.a[*].r", true},
		{"multi-match, all elements null", `{"a":[{"r":null},{"r":null}]}`, "$.a[*].r", false},
		{"wildcard over an empty array matches nothing", `{"a":[]}`, "$.a[*]", false},
		{"path to an empty array", `{"a":[]}`, "$.a", false},
		{"path to an array holding only null", `{"a":[null]}`, "$.a", false},
		{"path to a non-empty array", `{"a":["x"]}`, "$.a", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ok, err := Exists(c.json, c.expr)
			if ok != c.wantOK {
				t.Fatalf("Exists(%s, %s) = %v (err %v), want %v", c.json, c.expr, ok, err, c.wantOK)
			}
			if c.wantOK && err != nil {
				t.Fatalf("Exists(%s, %s) returned error: %v", c.json, c.expr, err)
			}
			if !c.wantOK && err == nil {
				t.Fatalf("Exists(%s, %s) returned no error, want one", c.json, c.expr)
			}
		})
	}
}
