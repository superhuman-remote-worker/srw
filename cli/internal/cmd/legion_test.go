package cmd

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

// legionFixture is the wire fixture of GET /api/me/legion that the server's
// wire test writes and the Cockpit reads: the contract, pretty-printed.
func legionFixture(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "cockpit", "src", "app", "core", "models", "fixtures", "legion.json"))
	if err != nil {
		t.Fatalf("the legion fixture is missing: %v", err)
	}
	return data
}

// legionVariant is the fixture with a change.
func legionVariant(t *testing.T, change func(read map[string]any)) []byte {
	t.Helper()
	var read map[string]any
	if err := json.Unmarshal(legionFixture(t), &read); err != nil {
		t.Fatal(err)
	}
	change(read)
	data, err := json.Marshal(read)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// museColor gives Muse Spark another colour: the admin's own hex, or a key.
// In the fixture it is lapis, and GPT-6.2 is teal; claude-opus-4-1, no
// longer in the catalog, shares copper with Claude Opus 5.5 (one identity,
// one colour).
func museColor(custom any, key string) func(read map[string]any) {
	return func(read map[string]any) {
		color := read["models"].(map[string]any)["muse-spark-1.3"].(map[string]any)["color"].(map[string]any)
		color["custom"], color["default"] = custom, key
	}
}

// legionServer serves a read and keeps the view header of each request.
func legionServer(h *harness, body []byte) *[]string {
	views := &[]string{}
	h.handle("GET /api/me/legion", func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		*views = append(*views, r.Header.Get("X-Admin-View-As"))
		h.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	})
	return views
}

var escapes = regexp.MustCompile("\x1b\\[[0-9;]*m")

// visible is the output as a person sees it, without the colour escapes.
func visible(text string) string { return escapes.ReplaceAllString(text, "") }

// lineOf is the first visible line that starts with prefix.
func lineOf(t *testing.T, out, prefix string) string {
	t.Helper()
	for _, line := range strings.Split(visible(out), "\n") {
		if strings.HasPrefix(line, prefix) {
			return line
		}
	}
	t.Fatalf("no line starts with %q in:\n%s", prefix, visible(out))
	return ""
}

// linesAfter are the visible lines after the first that starts with prefix.
func linesAfter(t *testing.T, out, prefix string, count int) []string {
	t.Helper()
	lines := strings.Split(visible(out), "\n")
	for index, line := range lines {
		if strings.HasPrefix(line, prefix) && index+count < len(lines) {
			return lines[index+1 : index+1+count]
		}
	}
	t.Fatalf("no line starts with %q in:\n%s", prefix, visible(out))
	return nil
}

func widest(out string) int {
	columns := 0
	for _, line := range strings.Split(visible(out), "\n") {
		columns = max(columns, displayWidth(line))
	}
	return columns
}

// The fixture in a pipe: no colour, so letters, and no width, so the
// legend under the grid. Frames are sorted by name, "No project" last.
const legionInAPipe = `Ada's Project
A

Bob's Project (Bob)
e e f

Ops
d
D D C D d c f a

Platform
A
C A D C C d d d d +9

Research
a
A C A A A b a d

No project
f f

40 units, 3 officers, 6 projects (all data)

Dots by model
a Claude Opus 5.5 · Anthropic                 10
b claude-opus-4-1 — no longer in the catalog   1
c DeepSeek V4.1 Flash · DeepSeek               6
d GPT-6.2 · OpenAI                            11
e Muse Spark 1.3 · Meta                        2
f model not known                              4
Upper case: working, or waiting for you
Officers appear above the other dots

Units by state
waiting for you                                8
working                                        7
standing by                                   21
paused                                         4
`

func TestLegionInAPipeIsLettersWithTheLegendBelow(t *testing.T) {
	h := newHarness(t)
	h.login()
	views := legionServer(h, legionFixture(t))
	out, errOut, code := h.run("", "legion")
	if code != exit.OK {
		t.Fatalf("%d %s", code, errOut)
	}
	if out != legionInAPipe {
		t.Errorf("got:\n%s\nwant:\n%s", out, legionInAPipe)
	}
	// The full view's read: every frame, the server's 13 dots, no view;
	// then who the caller is, for their personal project's name.
	if got := h.requests[len(h.requests)-2:]; got[0] != "GET /api/me/legion" || got[1] != "GET /api/auth/me" {
		t.Errorf("requests: %v", got)
	}
	if len(*views) != 1 || (*views)[0] != "" {
		t.Errorf("a view header was sent: %q", *views)
	}
}

func TestLegionDrawsNamedOfficersTogether(t *testing.T) {
	h := newHarness(t)
	h.login()
	body := legionVariant(t, func(read map[string]any) {
		for _, frame := range read["centuries"].([]any) {
			c := frame.(map[string]any)
			if c["project_name"] == "Platform" {
				c["officers"] = []any{c["officer"], c["officer"]}
				c["officer"] = nil
			}
		}
	})
	legionServer(h, body)
	out, errOut, code := h.run("", "legion")
	if code != exit.OK || !strings.Contains(out, "Platform\nA A\nC A D") {
		t.Errorf("%d %s %s", code, errOut, out)
	}
}

func TestLegionDrawsDotsInTheModelsColours(t *testing.T) {
	h := newHarness(t)
	h.login()
	legionServer(h, legionFixture(t))
	h.stdoutTerminal, h.width = true, 100
	h.env["COLORTERM"], h.env["TERM"] = "truecolor", "xterm-256color"
	out, errOut, code := h.run("", "legion")
	if code != exit.OK {
		t.Fatalf("%d %s", code, errOut)
	}
	// Ada's working session is a ringed dot in copper, the colour
	// claude-opus-4-1 has too (its name is Anthropic's): one identity is one
	// colour, and the legend names both models. DeepSeek's custom blue is
	// drawn as it is; Bob's two Muse Spark units are lapis; Bob's last unit
	// has no model: "none".
	copper := "\x1b[38;2;212;138;77m●\x1b[39m"
	lapis, none := "\x1b[38;2;122;155;198m●\x1b[39m", "\x1b[38;2;134;126;118m●\x1b[39m"
	want(t, out,
		"Ada's Project",
		"\x1b[38;2;212;138;77m⊙\x1b[39m",
		lapis+" "+lapis+" "+none,
		"\x1b[38;2;59;130;246m⊙\x1b[39m",
		"a "+copper+" Claude Opus 5.5 · Anthropic",
		"b "+copper+" claude-opus-4-1 — no longer in the catalog",
		"e "+lapis+" Muse Spark 1.3 · Meta",
		"⊙ working, or waiting for you",
	)
	// The legend stands to the right of the grid.
	if line := lineOf(t, out, "Ada's Project"); !strings.HasSuffix(line, "40 units, 3 officers, 6 projects (all data)") {
		t.Errorf("the legend is not beside the grid: %q", line)
	}
	// The officer of Platform is awake: a ring in its own first row.
	rows := linesAfter(t, out, "Platform", 2)
	if !strings.HasPrefix(rows[0], "⊙") || !strings.HasPrefix(rows[1], "⊙ ⊙ ⊙ ⊙ ⊙ ● ● ● ● +9") {
		t.Errorf("Platform's rows: %q", rows)
	}
	if columns := widest(out); columns > 100 {
		t.Errorf("a line takes %d columns of 100", columns)
	}
}

func TestLegionInkIsTheTerminalsOwnColour(t *testing.T) {
	h := newHarness(t)
	h.login()
	legionServer(h, legionVariant(t, museColor(nil, "ink")))
	h.stdoutTerminal, h.env["COLORTERM"] = true, "truecolor"
	out, _, code := h.run("", "legion")
	if code != exit.OK {
		t.Fatal(code)
	}
	// No escape around an ink dot or its swatch.
	want(t, out, "\n● ● \x1b[38;2;134;126;118m●\x1b[39m\n", "e ● Muse Spark 1.3 · Meta")
}

func TestLegionAt256ColoursUsesTheNearestEntry(t *testing.T) {
	h := newHarness(t)
	h.login()
	legionServer(h, legionFixture(t))
	h.stdoutTerminal, h.width = true, 100
	h.env["TERM"] = "xterm-256color"
	out, _, code := h.run("", "legion")
	if code != exit.OK {
		t.Fatal(code)
	}
	want(t, out, "\x1b[38;5;173m⊙\x1b[39m", "\x1b[38;5;244m●\x1b[39m", "\x1b[38;5;104m●\x1b[39m", "\x1b[38;5;69m⊙\x1b[39m")
	if strings.Contains(out, "38;2;") {
		t.Error("24-bit colour without COLORTERM")
	}
	if rows := linesAfter(t, out, "Platform", 2); !strings.HasPrefix(rows[1], "⊙ ⊙ ⊙ ⊙ ⊙ ● ● ● ● +9") {
		t.Errorf("Platform's rows: %q", rows)
	}
}

func TestLegionDrawsLettersWithoutColourAt16ColoursAndOnACollision(t *testing.T) {
	cases := []struct {
		name    string
		body    func(t *testing.T) []byte
		env     map[string]string
		colours bool
	}{
		{"NO_COLOR", legionFixture, map[string]string{"NO_COLOR": "1", "COLORTERM": "truecolor"}, false},
		{"TERM=dumb", legionFixture, map[string]string{"TERM": "dumb", "COLORTERM": "truecolor"}, false},
		{"16 colours", legionFixture, map[string]string{"TERM": "xterm"}, true},
		// Muse Spark's own #60b0b0 and GPT-6.2's teal are one 256-colour entry.
		{"two colours alike at 256", func(t *testing.T) []byte { return legionVariant(t, museColor("#60b0b0", "lapis")) },
			map[string]string{"TERM": "xterm-256color"}, true},
	}
	for _, each := range cases {
		t.Run(each.name, func(t *testing.T) {
			h := newHarness(t)
			h.login()
			legionServer(h, each.body(t))
			h.stdoutTerminal, h.width = true, 100
			for name, value := range each.env {
				h.env[name] = value
			}
			out, errOut, code := h.run("", "legion")
			if code != exit.OK {
				t.Fatalf("%d %s", code, errOut)
			}
			if rows := linesAfter(t, out, "Platform", 2); rows[0] != "A" || !strings.HasPrefix(rows[1], "C A D C C d d d d +9") {
				t.Errorf("Platform's rows: %q", rows)
			}
			want(t, visible(out), "Upper case: working, or waiting for you")
			if strings.Contains(out, "\x1b[") != each.colours {
				t.Errorf("colour escapes: %v, want %v", strings.Contains(out, "\x1b["), each.colours)
			}
		})
	}
}

func TestLegionCollisionIsTwoDifferentColoursThatLookTheSame(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.stdoutTerminal = true
	run := func(body []byte, env map[string]string) string {
		t.Helper()
		legionServer(h, body)
		h.env = env
		out, errOut, code := h.run("", "legion")
		if code != exit.OK {
			t.Fatalf("%d %s", code, errOut)
		}
		return out
	}
	truecolor, colors256 := map[string]string{"COLORTERM": "truecolor"}, map[string]string{"TERM": "xterm-256color"}
	dots := func(out string) bool {
		return strings.HasPrefix(linesAfter(t, out, "Platform", 2)[1], "⊙ ⊙ ⊙ ⊙ ⊙ ● ● ● ● +9")
	}
	// The committed fixture: claude-opus-4-1 and Claude Opus 5.5 share copper,
	// one identity, so dots at every depth with colours enough.
	for _, env := range []map[string]string{truecolor, colors256} {
		if out := run(legionFixture(t), env); !dots(out) {
			t.Errorf("one shared colour drew letters (%v):\n%s", env, visible(out))
		}
	}
	// Muse Spark's own hex is GPT-6.2's teal exactly: two identities, one
	// colour, so letters, each in that colour.
	out := run(legionVariant(t, museColor("#5fb0a8", "lapis")), truecolor)
	want(t, out, "\x1b[38;2;95;176;168md\x1b[39m", "\x1b[38;2;95;176;168me\x1b[39m")
	// #60b0b0 differs from teal in 24 bits and is the same entry at 256.
	near := legionVariant(t, museColor("#60b0b0", "lapis"))
	if out := run(near, truecolor); !dots(out) {
		t.Errorf("two different 24-bit colours drew letters:\n%s", visible(out))
	}
	out = run(near, colors256)
	want(t, out, "\x1b[38;5;73md\x1b[39m", "\x1b[38;5;73me\x1b[39m")
	// At 16 colours the letters are coloured from the sixteen.
	out = run(legionFixture(t), map[string]string{"TERM": "xterm"})
	if !regexp.MustCompile("\x1b\\[(3[0-7]|9[0-7])m[a-f]\x1b\\[39m").MatchString(out) {
		t.Errorf("no letter in one of the sixteen colours:\n%q", out)
	}
}

func TestLegionForcedColourGoesIntoAPipe(t *testing.T) {
	h := newHarness(t)
	h.login()
	legionServer(h, legionFixture(t))
	h.env["FORCE_COLOR"], h.env["COLORTERM"] = "1", "truecolor"
	out, _, _ := h.run("", "legion")
	want(t, out, "\x1b[38;2;212;138;77m⊙\x1b[39m")
	delete(h.env, "FORCE_COLOR")
	h.env["CLICOLOR_FORCE"] = "0"
	if out, _, _ := h.run("", "legion"); strings.Contains(out, "\x1b[") {
		t.Error("CLICOLOR_FORCE=0 forced colour")
	}
}

func TestLegionUnder80ColumnsPutsTheLegendBelow(t *testing.T) {
	h := newHarness(t)
	h.login()
	long := strings.Repeat("Quarterly infrastructure review ", 3)
	legionServer(h, legionVariant(t, func(read map[string]any) {
		read["centuries"].([]any)[0].(map[string]any)["project_name"] = long
	}))
	h.stdoutTerminal, h.width = true, 60
	h.env["COLORTERM"] = "truecolor"
	out, errOut, code := h.run("", "legion")
	if code != exit.OK {
		t.Fatalf("%d %s", code, errOut)
	}
	if line := lineOf(t, out, "Ada's Project"); line != "Ada's Project" {
		t.Errorf("the legend is beside the grid at 60 columns: %q", line)
	}
	if line := lineOf(t, out, "Quarterly"); line != "Quarterly infrastructure revi…" {
		t.Errorf("the long name: %q", line)
	}
	if !strings.Contains(visible(out), "No project\n● ●\n\n40 units, 3 officers, 6 projects (all data)\n") {
		t.Errorf("the legend does not follow the grid:\n%s", visible(out))
	}
	if columns := widest(out); columns > 60 {
		t.Errorf("a line takes %d columns of 60", columns)
	}
	// At 30 columns the legend's labels are cut to fit.
	h.width = 30
	out, _, _ = h.run("", "legion")
	if columns := widest(out); columns > 30 {
		t.Errorf("a line takes %d columns of 30:\n%s", columns, visible(out))
	}
	want(t, visible(out), "b ● claude-opus-4-1 — no…    1")
}

// The caller's own personal project ("Ada's Project", ...0005 in the
// fixture) is "Personal project" and sorts as that; Bob's keeps its name.
const legionWithYourPersonalProject = `Bob's Project (Bob)
e e f

Ops
d
D D C D d c f a

Personal project
A

Platform
`

func TestLegionNamesYourOwnPersonalProject(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.identity["user"].(map[string]any)["default_project_id"] = "22222222-2222-4222-8222-000000000005"
	legionServer(h, legionFixture(t))
	out, errOut, code := h.run("", "legion")
	if code != exit.OK {
		t.Fatalf("%d %s", code, errOut)
	}
	if !strings.HasPrefix(out, legionWithYourPersonalProject) || strings.Contains(out, "Ada's Project") {
		t.Errorf("got:\n%s", out)
	}
	// -o json is the server's answer: the stored name, and no second request.
	before := len(h.requests)
	out, _, _ = h.run("", "legion", "-o", "json")
	if !strings.Contains(out, `"Ada's Project"`) || strings.Contains(out, "Personal project") {
		t.Errorf("-o json: %s", out)
	}
	if got := h.requests[before:]; len(got) != 1 || got[0] != "GET /api/me/legion" {
		t.Errorf("-o json requests: %v", got)
	}
}

func TestLegionKeepsANameYouChoseAndTheStoredNamesWithoutAnIdentity(t *testing.T) {
	h := newHarness(t)
	h.login()
	legionServer(h, legionFixture(t))
	// Platform is the caller's personal project, renamed: it stays Platform.
	h.identity["user"].(map[string]any)["default_project_id"] = "22222222-2222-4222-8222-000000000001"
	if out, errOut, code := h.run("", "legion"); code != exit.OK || out != legionInAPipe {
		t.Errorf("a chosen name: %d %s\n%s", code, errOut, out)
	}
	// /api/auth/me failing costs nothing but the name.
	h.handle("GET /api/auth/me", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	if out, errOut, code := h.run("", "legion"); code != exit.OK || out != legionInAPipe || errOut != "" {
		t.Errorf("no identity: %d %q\n%s", code, errOut, out)
	}
}

func TestLegionJSONIsTheReadUnchanged(t *testing.T) {
	h := newHarness(t)
	h.login()
	fixture := legionFixture(t)
	legionServer(h, fixture)
	out, errOut, code := h.run("", "legion", "-o", "json")
	if code != exit.OK {
		t.Fatalf("%d %s", code, errOut)
	}
	if out != string(fixture) {
		t.Errorf("-o json is not the served bytes:\n%s", out)
	}
	// The server sends compact JSON; it prints as the same document, in
	// the server's key order and number spelling.
	var compact bytes.Buffer
	if err := json.Compact(&compact, fixture); err != nil {
		t.Fatal(err)
	}
	legionServer(h, compact.Bytes())
	h.env["SRW_OUTPUT"] = "json"
	if out, _, _ := h.run("", "legion"); out != string(fixture) {
		t.Errorf("compact JSON did not print as the read:\n%s", out)
	}
	delete(h.env, "SRW_OUTPUT")
	out, _, code = h.run("", "legion", "-o", "yaml")
	if code != exit.OK || !strings.HasPrefix(out, "generated_at: \"2026-12-03T08:00:00Z\"\nview: all\ntotals:\n") {
		t.Errorf("yaml: %d\n%s", code, out)
	}
	want(t, out, "projects_total: 6", "      custom: '#3b82f6'", "  - project_id: null")
}

func TestLegionHasNoNameOutput(t *testing.T) {
	h := newHarness(t)
	h.login()
	legionServer(h, legionFixture(t))
	before := len(h.requests)
	_, errOut, code := h.run("", "legion", "-o", "name")
	if code != exit.Usage || !strings.Contains(errOut, "this command has no name output") {
		t.Errorf("%d %s", code, errOut)
	}
	if len(h.requests) != before {
		t.Errorf("a refused command asked the server: %v", h.requests[before:])
	}
}

func TestLegionMineSendsTheViewHeader(t *testing.T) {
	h := newHarness(t)
	h.login()
	views := legionServer(h, legionFixture(t))
	if _, errOut, code := h.run("", "legion", "--mine", "-o", "json"); code != exit.OK {
		t.Fatalf("%d %s", code, errOut)
	}
	h.run("", "legion")
	if len(*views) != 2 || (*views)[0] != "user" || (*views)[1] != "" {
		t.Errorf("view headers: %q", *views)
	}
}

func TestLegionFromAnOlderServerNamesItsVersion(t *testing.T) {
	h := newHarness(t)
	h.login()
	// No legion route: FastAPI's 404 for a path it does not serve.
	_, errOut, code := h.run("", "legion")
	if code != exit.NotFound {
		t.Errorf("code %d", code)
	}
	want(t, errOut, "error: the server runs SRW 0.3.1, which has no legion (GET /api/me/legion): it is older than this srw",
		"hint: the legion needs a newer server; `srw version` shows both versions")
	if strings.Contains(errOut, "does not exist") {
		t.Errorf("the generic answer: %s", errOut)
	}
	_, errOut, _ = h.run("", "legion", "-o", "json")
	var answer struct {
		Error struct {
			Message string `json:"message"`
			Status  int    `json:"status"`
		} `json:"error"`
	}
	if json.Unmarshal([]byte(errOut), &answer) != nil || answer.Error.Status != 404 || !strings.Contains(answer.Error.Message, "SRW 0.3.1") {
		t.Errorf("-o json: %s", errOut)
	}
	// A server older than the version route does not say its version.
	h.info = nil
	_, errOut, code = h.run("", "legion")
	if code != exit.NotFound || !strings.Contains(errOut, "it is older than this srw and does not say its version") {
		t.Errorf("%d %s", code, errOut)
	}
}

func TestLegionWithNoUnitsSaysSo(t *testing.T) {
	h := newHarness(t)
	h.login()
	legionServer(h, []byte(`{"generated_at":"2026-12-03T08:00:00Z","view":"mine","totals":{"units":0,"officers":0,`+
		`"working":0,"waiting":0,"standing_by":0,"paused":0},"projects_total":0,"models":{},"centuries":[]}`))
	out, _, code := h.run("", "legion")
	if code != exit.OK || out != "No one in the field yet. Your sessions, jobs and automations fall in here.\n" {
		t.Errorf("%d %q", code, out)
	}
}

func TestLegionPrintsNoEscapeAServerSent(t *testing.T) {
	h := newHarness(t)
	h.login()
	legionServer(h, legionVariant(t, func(read map[string]any) {
		read["centuries"].([]any)[0].(map[string]any)["project_name"] = "Evil\x1b]0;owned\x07‮Name"
		read["models"].(map[string]any)["gpt-6.2"].(map[string]any)["label"] = "GPT\x1b[2J"
	}))
	out, _, code := h.run("", "legion")
	if code != exit.OK || strings.ContainsAny(out, "\x1b\x07‮") {
		t.Errorf("%d %q", code, out)
	}
	want(t, out, "Evil ]0;owned Name", "d GPT [2J · OpenAI")
}

func TestLegionColourDecision(t *testing.T) {
	refuse := func() bool { return false }
	cases := []struct {
		name     string
		env      map[string]string
		terminal bool
		enable   func() bool
		want     colorDepth
	}{
		{"NO_COLOR wins over FORCE_COLOR", map[string]string{"NO_COLOR": "1", "FORCE_COLOR": "1"}, true, nil, noColor},
		{"a pipe", map[string]string{"COLORTERM": "truecolor"}, false, nil, noColor},
		{"FORCE_COLOR into a pipe", map[string]string{"FORCE_COLOR": "1"}, false, nil, color16},
		{"CLICOLOR_FORCE into a pipe", map[string]string{"CLICOLOR_FORCE": "1", "TERM": "xterm-256color"}, false, nil, color256},
		{"CLICOLOR_FORCE=0", map[string]string{"CLICOLOR_FORCE": "0"}, false, nil, noColor},
		{"TERM=dumb", map[string]string{"TERM": "dumb", "COLORTERM": "truecolor"}, true, nil, noColor},
		{"a console without escape sequences", map[string]string{"WT_SESSION": "x"}, true, refuse, noColor},
		{"forced on such a console", map[string]string{"FORCE_COLOR": "1"}, true, refuse, color16},
		{"COLORTERM=truecolor", map[string]string{"COLORTERM": "truecolor", "TERM": "xterm"}, true, nil, color24bit},
		{"COLORTERM=24bit", map[string]string{"COLORTERM": "24bit"}, true, nil, color24bit},
		{"Windows Terminal", map[string]string{"WT_SESSION": "x"}, true, func() bool { return true }, color24bit},
		{"256color", map[string]string{"TERM": "screen-256color"}, true, nil, color256},
		{"otherwise 16", map[string]string{"TERM": "xterm"}, true, nil, color16},
	}
	for _, each := range cases {
		facts := terminalFacts{getenv: func(name string) string { return each.env[name] }, terminal: each.terminal, enable: each.enable}
		if got := detectColor(facts); got != each.want {
			t.Errorf("%s: %d, want %d", each.name, got, each.want)
		}
	}
	legacy := terminalFacts{getenv: func(string) string { return "" }, windows: true}
	if !legacyConsole(legacy) {
		t.Error("a Windows console without WT_SESSION is not legacy")
	}
	legacy.getenv = func(name string) string { return map[string]string{"WT_SESSION": "x"}[name] }
	if legacyConsole(legacy) || legacyConsole(terminalFacts{getenv: func(string) string { return "" }}) {
		t.Error("Windows Terminal or another system is legacy")
	}
}

func TestLegionOnALegacyConsoleDrawsLetters(t *testing.T) {
	var read legionRead
	if err := json.Unmarshal(legionFixture(t), &read); err != nil {
		t.Fatal(err)
	}
	out := renderLegion(read, legionStyle{depth: color24bit, noRing: true, width: 100})
	if strings.Contains(out, "⊙") || !strings.Contains(visible(out), "Upper case: working") {
		t.Errorf("the ring on a console that cannot draw it:\n%s", visible(out))
	}
}

func TestLegionLettersFollowTheLegendOrder(t *testing.T) {
	// Two models with one label are told apart by their ids, every time; a
	// model the answer does not describe has its letter like the others.
	read := legionRead{
		Models: map[string]legionModel{
			"m-b": {Label: "Same"}, "m-a": {Label: "Same"}, "m-c": {Label: "another"},
		},
		Centuries: []legionCentury{{Units: []legionDot{
			{State: "working", Model: ptr("m-a")}, {State: "paused", Model: ptr("m-b")},
			{State: "paused", Model: ptr("m-c")}, {State: "paused"}, {State: "waiting", Model: ptr("m-x")},
		}}},
	}
	for range 20 {
		out := renderLegion(read, legionStyle{depth: noColor})
		if !strings.HasPrefix(out, "No project\nC d a e B\n") || strings.ContainsRune(out, 0) {
			t.Fatalf("the letters moved:\n%q", out)
		}
		want(t, out, "a another", "b m-x", "c Same", "d Same", "e model not known")
	}
}

func ptr(text string) *string { return &text }

func TestLegionPlusNFitsTheWidth(t *testing.T) {
	// A full row of 13 dots takes 25 columns; " +120" after it needs 30.
	century := legionCentury{}
	for range 13 {
		century.Units = append(century.Units, legionDot{State: "paused"})
	}
	century.More.Count = 120
	read := legionRead{Centuries: []legionCentury{century}}
	full := strings.TrimSpace(strings.Repeat("a ", 13))
	for width, rows := range map[int][]string{
		30: {full + " +120"},
		27: {full, "+120"},
		26: {full, "+120"},
		24: {strings.TrimSpace(strings.Repeat("a ", 12)), "a +120"},
	} {
		out := renderLegion(read, legionStyle{depth: noColor, width: width})
		if got := linesAfter(t, out, "No project", len(rows)); strings.Join(got, "\n") != strings.Join(rows, "\n") {
			t.Errorf("%d columns: %q, want %q", width, got, rows)
		}
		if columns := widest(out); columns > width {
			t.Errorf("%d columns: a line takes %d:\n%s", width, columns, out)
		}
	}
}

func TestLegionMeasuresWideCharacters(t *testing.T) {
	for text, columns := range map[string]int{"Research": 8, "研究プロジェクト": 16, "café": 4, "é": 1, "🚀 Launch": 9, "●⊙": 2} {
		if got := displayWidth(text); got != columns {
			t.Errorf("%q: %d columns, want %d", text, got, columns)
		}
	}
	if got := cut("研究プロジェクト", 7); got != "研究プ…" {
		t.Errorf("cut: %q", got)
	}
}
