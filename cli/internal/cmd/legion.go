package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/spf13/cobra"

	"github.com/superhuman-remote-worker/srw/cli/internal/api"
	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/output"
	"github.com/superhuman-remote-worker/srw/cli/internal/routes"
)

// legionRead is the part of GET /api/me/legion the grid draws.
type legionRead struct {
	View   string `json:"view"`
	Totals struct {
		Units      int `json:"units"`
		Officers   int `json:"officers"`
		Working    int `json:"working"`
		Waiting    int `json:"waiting"`
		StandingBy int `json:"standing_by"`
		Paused     int `json:"paused"`
	} `json:"totals"`
	ProjectsTotal int                    `json:"projects_total"`
	Models        map[string]legionModel `json:"models"`
	Centuries     []legionCentury        `json:"centuries"`
}

type legionModel struct {
	Label string  `json:"label"`
	Maker *string `json:"maker"`
	Color struct {
		Custom  *string `json:"custom"`
		Default string  `json:"default"`
	} `json:"color"`
	// InCatalog is false for a model the catalogue no longer knows; an
	// older server does not send it.
	InCatalog *bool `json:"in_catalog"`
}

// legionCentury is a project's frame.
type legionCentury struct {
	ProjectID   *string     `json:"project_id"`
	ProjectName *string     `json:"project_name"`
	OwnerName   *string     `json:"owner_name"`
	Officer     *legionDot  `json:"officer"`
	Officers    []legionDot `json:"officers"`
	Units       []legionDot `json:"units"`
	More        struct {
		Count int `json:"count"`
	} `json:"more"`
}

// A server can return a commissioned session alongside the named officers.
func (c legionCentury) officerDots() []legionDot {
	if c.Officer == nil {
		return c.Officers
	}
	return append([]legionDot{*c.Officer}, c.Officers...)
}

// legionDot is what a unit's or an officer's dot shows: its state and its
// model.
type legionDot struct {
	State string  `json:"state"`
	Model *string `json:"model"`
}

// Grid geometry.
const (
	// legionWide is the terminal width from which the legend stands to the
	// right of the grid; below it, or when the width is unknown, it
	// stands under the grid.
	legionWide = 80
	// legionNameColumns is where a project's name is cut.
	legionNameColumns = 30
	// legionDotsPerRow is a frame's row: the read sends at most 13 dots.
	legionDotsPerRow = 13
	legionGap        = 3
)

// legionMakers are the display names of the maker codes the read sends.
var legionMakers = map[string]string{
	"anthropic": "Anthropic", "deepseek": "DeepSeek", "openai": "OpenAI", "moonshot": "Moonshot",
	"google": "Google", "qwen": "Qwen", "minimax": "MiniMax", "zai": "Z.ai", "meta": "Meta",
	"mistral": "Mistral", "xai": "xAI",
}

func (a *App) legionCommand() *cobra.Command {
	var mine bool
	command := &cobra.Command{
		Use:   "legion",
		Short: "Show your jobs, automations and sessions as dots, one block per project",
		Long: "Show your legion, as the Cockpit does: one block per project, its officers\n" +
			"first, then one dot per job, automation or session in the colour of\n" +
			"its model. A ringed dot (⊙) is working or waiting for you. A block shows at\n" +
			"most 13 unit dots. +N counts the rest. The legend names the models with the dots\n" +
			"of each, and counts all units by state.\n\n" +
			"Models can share a colour (a maker's, the same default pick, or an admin's\n" +
			"choice); the legend names every model of a colour. Without colour (NO_COLOR,\n" +
			"a pipe), on a terminal of 16 colours, or where two different colours would\n" +
			"look the same, the dots are letters: each model has its letter in the legend,\n" +
			"in upper case for working or waiting.\n\n" +
			"A token with the admin scope sees everyone's jobs, automations and officers,\n" +
			"as \"All data\" in the Cockpit; --mine shows what \"Only my data\" shows.\n" +
			"-o json or -o yaml prints the server's answer unchanged. The token needs\n" +
			"jobs:read; sessions show only with chat:read as well.",
		Example: "  srw legion\n  srw legion --mine\n  srw legion -o json | jq .totals",
		Args:    noArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			return a.legion(command.Context(), mine)
		},
	}
	command.Flags().BoolVar(&mine, "mine", false, "Show what a member sees, as \"Only my data\" does for an admin in the Cockpit")
	return command
}

// legion reads the caller's legion and prints it.
func (a *App) legion(ctx context.Context, mine bool) error {
	format, err := a.format()
	if err != nil {
		return err
	}
	if format == output.Name {
		return exit.Usagef("this command has no name output")
	}
	_, client, err := a.connect(true)
	if err != nil {
		return err
	}
	request := api.Request{Method: routes.Legion.Method, Path: routes.Legion.Path, Known: true}
	if mine {
		request.Header = http.Header{"X-Admin-View-As": {"user"}}
	}
	response, err := client.Send(ctx, request)
	if err != nil {
		return a.legionMissing(ctx, client, err)
	}
	if format != output.Default {
		return output.Document(a.Out, format, response.Body)
	}
	var read legionRead
	if err := json.Unmarshal(response.Body, &read); err != nil {
		return exit.New(exit.Failed, "the server's answer is not a legion: %v", err)
	}
	read = personalName(read, a.ownPersonalProject(ctx, client))
	facts := terminalFacts{
		getenv: a.Getenv, terminal: a.StdoutIsTerminal,
		windows: runtime.GOOS == "windows", enable: a.EnableColor,
	}
	style := legionStyle{depth: detectColor(facts), noRing: legacyConsole(facts), width: a.TerminalWidth}
	_, err = io.WriteString(a.Out, renderLegion(read, style))
	return err
}

// personalProjectLabel is the caller's own personal project's name in the
// terminal view, as in the Cockpit (owner, 2026-12-08).
const personalProjectLabel = "Personal project"

// generatedPersonalName matches the names the server gives a personal project
// when it creates it: "<display name>'s Project", or "…'s Workspace" from
// older installs.
var generatedPersonalName = regexp.MustCompile(`'s (Project|Workspace)$`)

// ownPersonalProject is the id of the caller's own personal project, from
// GET /api/auth/me (any token may read it); "" when the answer does not say,
// and then every block keeps the server's name.
func (a *App) ownPersonalProject(ctx context.Context, client *api.Client) string {
	response, err := client.Send(ctx, api.Request{Method: routes.AuthMe.Method, Path: routes.AuthMe.Path, Known: true})
	if err != nil {
		return ""
	}
	var who identity
	if json.Unmarshal(response.Body, &who) != nil || who.User.DefaultProjectID == nil {
		return ""
	}
	return *who.User.DefaultProjectID
}

// personalName names the caller's own personal project "Personal project"
// while it keeps its generated name, before the blocks are sorted, as the
// Cockpit does: a name its owner chose stays, and another user's personal
// project keeps its name and owner. The terminal view only: -o json and
// -o yaml print the server's answer.
func personalName(read legionRead, own string) legionRead {
	if own == "" {
		return read
	}
	centuries := make([]legionCentury, len(read.Centuries))
	for index, century := range read.Centuries {
		if century.ProjectID != nil && strings.EqualFold(*century.ProjectID, own) &&
			century.ProjectName != nil && generatedPersonalName.MatchString(*century.ProjectName) {
			name := personalProjectLabel
			century.ProjectName = &name
		}
		centuries[index] = century
	}
	read.Centuries = centuries
	return read
}

// legionMissing says so when the server is older than the legion, naming
// its version, instead of the generic answer to a route it does not have.
func (a *App) legionMissing(ctx context.Context, client *api.Client, err error) error {
	var coded *exit.Error
	if !errors.As(err, &coded) || coded.Code != exit.NotFound || coded.Status != http.StatusNotFound {
		return err
	}
	missing := *coded
	missing.Message = "the server has no legion (GET /api/me/legion): it is older than this srw and does not say its version"
	if info, versionErr := a.serverVersion(ctx, client); versionErr == nil && info != nil && info.ReleaseVersion != "" {
		missing.Message = fmt.Sprintf("the server runs SRW %s, which has no legion (GET /api/me/legion): it is older than this srw",
			clean(info.ReleaseVersion))
	}
	missing.Hint = "the legion needs a newer server; `srw version` shows both versions"
	return &missing
}

// legionStyle is how the grid is drawn on this output.
type legionStyle struct {
	depth colorDepth
	// noRing: the ring glyph cannot be drawn (a legacy Windows console).
	noRing bool
	// width is the terminal's in columns, 0 when unknown.
	width int
}

// legendEntry is a model in the legend: its letter, its paint and how many
// of the dots shown run on it.
type legendEntry struct {
	// id is the model's id, empty for "model not known".
	id     string
	label  string
	letter rune
	paint  paint
	// identity is the colour the read names: a key (none included) or the
	// admin's own hex. Models of one identity share their colour.
	identity string
	dots     int
}

// textLine is a line of output and its width in columns; escapes take none.
type textLine struct {
	text  string
	width int
}

// lineBuilder builds a textLine.
type lineBuilder struct {
	text  strings.Builder
	width int
}

func (b *lineBuilder) plain(text string) *lineBuilder {
	b.text.WriteString(text)
	b.width += displayWidth(text)
	return b
}

// painted writes text in a colour; an empty sgr is the terminal's own.
func (b *lineBuilder) painted(text, sgr string) *lineBuilder {
	if sgr == "" {
		return b.plain(text)
	}
	b.text.WriteString("\x1b[" + sgr + "m" + text + "\x1b[39m")
	b.width += displayWidth(text)
	return b
}

func (b *lineBuilder) line() textLine { return textLine{b.text.String(), b.width} }

func plainLine(text string) textLine { return textLine{text, displayWidth(text)} }

// renderLegion draws the grid and its legend.
func renderLegion(read legionRead, style legionStyle) string {
	if len(read.Centuries) == 0 {
		return "No one in the field yet. Your sessions, jobs and automations fall in here.\n"
	}
	entries, entryOf := legendEntries(read)
	letters := style.depth == noColor || style.depth == color16 || style.noRing || collide(entries, style.depth)
	mark := func(dot legionDot) (string, string) {
		entry := entryOf(dot.Model)
		sgr := entry.paint.sgr(style.depth)
		ringed := dot.State == "working" || dot.State == "waiting"
		switch {
		case letters && ringed:
			return string(unicode.ToUpper(entry.letter)), sgr
		case letters:
			return string(entry.letter), sgr
		case ringed:
			return "⊙", sgr
		}
		return "●", sgr
	}
	grid := legionGrid(read, style, mark)
	if style.width >= legionWide {
		left := 0
		for _, line := range grid {
			left = max(left, line.width)
		}
		legend := legionLegend(read, entries, style, letters, style.width-left-legionGap)
		return besideEachOther(grid, legend, left)
	}
	legend := legionLegend(read, entries, style, letters, style.width)
	var out strings.Builder
	for _, line := range append(append(grid, textLine{}), legend...) {
		out.WriteString(line.text + "\n")
	}
	return out.String()
}

// legendEntries are the models of the dots in legend order (by label, "model
// not known" last), each with its letter, and a lookup of a dot's entry.
// Every entry exists, with its letter, before the lookup is returned: it
// only finds, it never creates.
func legendEntries(read legionRead) ([]*legendEntry, func(*string) *legendEntry) {
	byID := map[string]*legendEntry{}
	var unknown *legendEntry
	add := func(model *string) {
		if model == nil {
			if unknown == nil {
				unknown = &legendEntry{label: "model not known", paint: keyPaints["none"], identity: "none"}
			}
			return
		}
		if _, ok := byID[*model]; ok {
			return
		}
		// A model the answer does not describe is drawn as one not known,
		// under its own id.
		entry := &legendEntry{id: *model, label: clean(*model), paint: keyPaints["none"], identity: "none"}
		if described, ok := read.Models[*model]; ok {
			entry.label = clean(described.Label)
			if entry.label == "" || (described.InCatalog != nil && !*described.InCatalog) {
				entry.label = clean(*model)
			}
			if described.InCatalog != nil && !*described.InCatalog {
				entry.label += " — no longer in the catalog"
			} else if described.Maker != nil && legionMakers[*described.Maker] != "" {
				entry.label += " · " + legionMakers[*described.Maker]
			}
			entry.paint, entry.identity = paintOf(described.Color.Custom, described.Color.Default)
		}
		byID[*model] = entry
	}
	for id := range read.Models {
		add(&id)
	}
	for _, century := range read.Centuries {
		for _, officer := range century.officerDots() {
			add(officer.Model)
		}
		for _, unit := range century.Units {
			add(unit.Model)
		}
	}
	entries := make([]*legendEntry, 0, len(byID)+1)
	for _, entry := range byID {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		left, right := strings.ToLower(entries[i].label), strings.ToLower(entries[j].label)
		if left != right {
			return left < right
		}
		return entries[i].id < entries[j].id
	})
	if unknown != nil {
		entries = append(entries, unknown)
	}
	for index, entry := range entries {
		entry.letter = '?'
		if index < 26 {
			entry.letter = rune('a' + index)
		}
	}
	entryOf := func(model *string) *legendEntry {
		if model == nil {
			return unknown
		}
		return byID[*model]
	}
	for _, century := range read.Centuries {
		for _, officer := range century.officerDots() {
			entryOf(officer.Model).dots++
		}
		for _, unit := range century.Units {
			entryOf(unit.Model).dots++
		}
	}
	return entries, entryOf
}

// collide says two different colour identities look the same at a depth.
// Models that share an identity (two models of one maker, by default)
// share their colour as in the Cockpit, and the legend names them.
func collide(entries []*legendEntry, depth colorDepth) bool {
	identities := map[string]string{}
	for _, entry := range entries {
		sgr := entry.paint.sgr(depth)
		if identity, seen := identities[sgr]; seen && identity != entry.identity {
			return true
		}
		identities[sgr] = entry.identity
	}
	return false
}

// legionGrid is the left column: per frame its name, its officer in a row
// of its own, and its dots, frames sorted by name with "No project" last,
// as the Cockpit places them.
func legionGrid(read legionRead, style legionStyle, mark func(legionDot) (string, string)) []textLine {
	centuries := append([]legionCentury(nil), read.Centuries...)
	sort.SliceStable(centuries, func(i, j int) bool {
		left, right := centuries[i], centuries[j]
		if (left.ProjectID == nil) != (right.ProjectID == nil) {
			return right.ProjectID == nil
		}
		leftName, rightName := strings.ToLower(orEmpty(left.ProjectName)), strings.ToLower(orEmpty(right.ProjectName))
		if leftName != rightName {
			return leftName < rightName
		}
		return orEmpty(left.ProjectID) < orEmpty(right.ProjectID)
	})
	nameColumns, perRow := legionNameColumns, legionDotsPerRow
	if style.width > 0 {
		nameColumns = min(nameColumns, style.width)
		perRow = max(1, min(perRow, (style.width+1)/2))
	}
	var lines []textLine
	for index, century := range centuries {
		if index > 0 {
			lines = append(lines, textLine{})
		}
		name := "No project"
		if century.ProjectID != nil {
			name = clean(orEmpty(century.ProjectName))
			if century.OwnerName != nil && *century.OwnerName != "" {
				name += " (" + clean(*century.OwnerName) + ")"
			}
		}
		lines = append(lines, plainLine(cut(name, nameColumns)))
		var row *lineBuilder
		draw := func(dots []legionDot) {
			for position, unit := range dots {
				if position%perRow == 0 {
					if row != nil {
						lines = append(lines, row.line())
					}
					row = &lineBuilder{}
				} else {
					row.plain(" ")
				}
				row.painted(mark(unit))
			}
		}
		draw(century.officerDots())
		if row != nil {
			lines = append(lines, row.line())
			row = nil
		}
		draw(century.Units)
		if century.More.Count > 0 {
			more := "+" + strconv.Itoa(century.More.Count)
			switch {
			case row == nil:
				row = &lineBuilder{}
			case style.width > 0 && row.width+1+len(more) > style.width:
				// It does not fit after the last dot: a row of its own.
				lines = append(lines, row.line())
				row = &lineBuilder{}
			default:
				row.plain(" ")
			}
			row.plain(more)
		}
		if row != nil {
			lines = append(lines, row.line())
		}
	}
	return lines
}

// legionLegend is the right column: what the read holds in numbers, the
// models with their letters, colours and dots, what a ring and a first row
// mean, and every unit by state. columns is its width, 0 when unknown.
func legionLegend(read legionRead, entries []*legendEntry, style legionStyle, letters bool, columns int) []textLine {
	fit := func(text string) textLine {
		if columns > 0 {
			text = cut(text, columns)
		}
		return plainLine(text)
	}
	summary := fmt.Sprintf("%s, %s, %s", count(read.Totals.Units, "unit", "units"),
		count(read.Totals.Officers, "officer", "officers"), count(read.ProjectsTotal, "project", "projects"))
	if read.View == "all" {
		summary += " (all data)"
	}
	type legendRow struct {
		prefix textLine
		label  string
		count  int
	}
	var models []legendRow
	for _, entry := range entries {
		var prefix lineBuilder
		prefix.plain(string(entry.letter) + " ")
		if style.depth != noColor {
			prefix.painted("●", entry.paint.sgr(style.depth)).plain(" ")
		}
		models = append(models, legendRow{prefix.line(), entry.label, entry.dots})
	}
	states := []legendRow{
		{label: "waiting for you", count: read.Totals.Waiting},
		{label: "working", count: read.Totals.Working},
		{label: "standing by", count: read.Totals.StandingBy},
		{label: "paused", count: read.Totals.Paused},
	}
	labelColumns, countColumns := 0, 0
	for _, each := range append(append([]legendRow(nil), models...), states...) {
		labelColumns = max(labelColumns, each.prefix.width+displayWidth(each.label))
		countColumns = max(countColumns, len(strconv.Itoa(each.count)))
	}
	if columns > 0 {
		labelColumns = min(labelColumns, max(columns-2-countColumns, 1))
	}
	layout := func(each legendRow) textLine {
		label := cut(each.label, max(labelColumns-each.prefix.width, 1))
		padding := max(labelColumns-each.prefix.width-displayWidth(label), 0)
		number := strconv.Itoa(each.count)
		var line lineBuilder
		line.text.WriteString(each.prefix.text)
		line.width = each.prefix.width
		line.plain(label + strings.Repeat(" ", padding+2+countColumns-len(number)) + number)
		return line.line()
	}
	ring := "⊙ working, or waiting for you"
	if letters {
		ring = "Upper case: working, or waiting for you"
	}
	legend := []textLine{fit(summary), {}, fit("Dots by model")}
	for _, each := range models {
		legend = append(legend, layout(each))
	}
	legend = append(legend, fit(ring), fit("Officers appear above the other dots"), textLine{}, fit("Units by state"))
	for _, each := range states {
		legend = append(legend, layout(each))
	}
	return legend
}

// besideEachOther puts the legend to the right of the grid.
func besideEachOther(grid, legend []textLine, left int) string {
	var out strings.Builder
	for index := 0; index < max(len(grid), len(legend)); index++ {
		var line, beside textLine
		if index < len(grid) {
			line = grid[index]
		}
		if index < len(legend) {
			beside = legend[index]
		}
		out.WriteString(line.text)
		if beside.width > 0 {
			out.WriteString(strings.Repeat(" ", left-line.width+legionGap) + beside.text)
		}
		out.WriteString("\n")
	}
	return out.String()
}

func count(number int, one, many string) string {
	if number == 1 {
		return "1 " + one
	}
	return strconv.Itoa(number) + " " + many
}

func orEmpty(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// clean makes a name from the server safe to print in a terminal: a control
// character (an escape among them) becomes a space, and a format character
// (a direction override) is dropped. The zero-width joiner of an emoji stays.
func clean(text string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case unicode.IsControl(r):
			return ' '
		case r != 0x200d && unicode.Is(unicode.Cf, r):
			return -1
		}
		return r
	}, text)
}

// cut shortens a text to a number of columns, with an ellipsis.
func cut(text string, columns int) string {
	if displayWidth(text) <= columns {
		return text
	}
	var out strings.Builder
	width := 0
	for _, r := range text {
		if width+runeWidth(r) > columns-1 {
			break
		}
		out.WriteRune(r)
		width += runeWidth(r)
	}
	return strings.TrimRight(out.String(), " ") + "…"
}

// displayWidth is the columns a text takes in a terminal.
func displayWidth(text string) int {
	width := 0
	for _, r := range text {
		width += runeWidth(r)
	}
	return width
}

// wideRanges are the East Asian Wide and Fullwidth characters (Unicode
// EastAsianWidth.txt, the blocks a name is likely to hold): two columns.
var wideRanges = [][2]rune{
	{0x1100, 0x115f}, {0x231a, 0x231b}, {0x2329, 0x232a}, {0x23e9, 0x23ec}, {0x23f0, 0x23f0},
	{0x23f3, 0x23f3}, {0x25fd, 0x25fe}, {0x2614, 0x2615}, {0x2648, 0x2653}, {0x267f, 0x267f},
	{0x2693, 0x2693}, {0x26a1, 0x26a1}, {0x26aa, 0x26ab}, {0x26bd, 0x26be}, {0x26c4, 0x26c5},
	{0x26ce, 0x26ce}, {0x26d4, 0x26d4}, {0x26ea, 0x26ea}, {0x26f2, 0x26f3}, {0x26f5, 0x26f5},
	{0x26fa, 0x26fa}, {0x26fd, 0x26fd}, {0x2705, 0x2705}, {0x270a, 0x270b}, {0x2728, 0x2728},
	{0x274c, 0x274c}, {0x274e, 0x274e}, {0x2753, 0x2755}, {0x2757, 0x2757}, {0x2795, 0x2797},
	{0x27b0, 0x27b0}, {0x27bf, 0x27bf}, {0x2b1b, 0x2b1c}, {0x2b50, 0x2b50}, {0x2b55, 0x2b55},
	{0x2e80, 0x303e}, {0x3041, 0x33ff}, {0x3400, 0x4dbf}, {0x4e00, 0x9fff}, {0xa000, 0xa4cf},
	{0xa960, 0xa97f}, {0xac00, 0xd7a3}, {0xf900, 0xfaff}, {0xfe10, 0xfe19}, {0xfe30, 0xfe6f},
	{0xff00, 0xff60}, {0xffe0, 0xffe6}, {0x16fe0, 0x16fe4}, {0x17000, 0x18aff}, {0x1b000, 0x1b2ff},
	{0x1f004, 0x1f004}, {0x1f0cf, 0x1f0cf}, {0x1f18e, 0x1f18e}, {0x1f191, 0x1f19a}, {0x1f200, 0x1f251},
	{0x1f300, 0x1f64f}, {0x1f680, 0x1f6ff}, {0x1f7e0, 0x1f7eb}, {0x1f90c, 0x1f9ff}, {0x1fa70, 0x1faff},
	{0x20000, 0x2fffd}, {0x30000, 0x3fffd},
}

// runeWidth is the columns a character takes: none for a combining mark, a
// variation selector or a joiner, two for a wide one, else one. An
// ambiguous character (● ⊙ …) counts as one, as most terminals draw it.
func runeWidth(r rune) int {
	switch {
	case r == 0x200d, r >= 0xfe00 && r <= 0xfe0f, unicode.In(r, unicode.Mn, unicode.Me, unicode.Cf):
		return 0
	}
	for _, span := range wideRanges {
		if r < span[0] {
			break
		}
		if r <= span[1] {
			return 2
		}
	}
	return 1
}
