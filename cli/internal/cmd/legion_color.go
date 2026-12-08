package cmd

import (
	"fmt"
	"strconv"
	"strings"
)

// Colour for `srw legion`, hand-rolled: the CLI has no colour library, and
// the decision is a few environment rules (no-color.org, force-color.org,
// and the order termenv and colorprofile use).

// colorDepth is how many colours the terminal shows.
type colorDepth int

const (
	noColor colorDepth = iota
	color16
	color256
	color24bit
)

// terminalFacts is what the colour decision reads.
type terminalFacts struct {
	getenv func(string) string
	// terminal says stdout is a terminal.
	terminal bool
	// windows says srw runs on Windows.
	windows bool
	// enable switches a Windows console to escape sequences and says
	// whether that worked; nil needs nothing.
	enable func() bool
}

// detectColor decides the colour depth, in this order: NO_COLOR set → none;
// FORCE_COLOR, or CLICOLOR_FORCE other than 0, set → on; not a terminal or
// TERM=dumb → none; a Windows console that cannot be switched to escape
// sequences → none; COLORTERM truecolor or 24bit, or WT_SESSION → 24-bit;
// TERM with 256color → 256; else 16.
func detectColor(facts terminalFacts) colorDepth {
	if facts.getenv("NO_COLOR") != "" {
		return noColor
	}
	force := facts.getenv("CLICOLOR_FORCE")
	forced := facts.getenv("FORCE_COLOR") != "" || (force != "" && force != "0")
	switch {
	case forced:
		if facts.terminal && facts.enable != nil {
			facts.enable()
		}
	case !facts.terminal, facts.getenv("TERM") == "dumb":
		return noColor
	case facts.enable != nil && !facts.enable():
		return noColor
	}
	switch strings.ToLower(facts.getenv("COLORTERM")) {
	case "truecolor", "24bit":
		return color24bit
	}
	if facts.getenv("WT_SESSION") != "" {
		return color24bit
	}
	if strings.Contains(facts.getenv("TERM"), "256color") {
		return color256
	}
	return color16
}

// legacyConsole says the glyphs are drawn by a Windows console without
// Windows Terminal, which has no font fallback: only the WGL4 set shows, and
// the ring (⊙) is not in it.
func legacyConsole(facts terminalFacts) bool {
	return facts.windows && facts.getenv("WT_SESSION") == ""
}

// rgb is a colour of 24 bits.
type rgb struct{ r, g, b uint8 }

// paint is how a model is drawn: a colour, or the terminal's own foreground
// (the ink key, SGR 39), which suits light and dark terminals alike.
type paint struct {
	ink   bool
	color rgb
}

// keyPaints are the default colour keys of the legion read, plus none for a
// unit whose model is not known. The values are the Cockpit's dark theme
// (cockpit/src/styles/themes/_theme-config.scss, --model-<key>): a terminal
// is most often dark, and ink, the one key that is near black or white in
// a theme, is the terminal's own foreground.
var keyPaints = map[string]paint{
	"copper": {color: rgb{0xd4, 0x8a, 0x4d}},
	"lapis":  {color: rgb{0x7a, 0x9b, 0xc6}},
	"grey":   {color: rgb{0x9a, 0x9a, 0xa6}},
	"ink":    {ink: true},
	"teal":   {color: rgb{0x5f, 0xb0, 0xa8}},
	"violet": {color: rgb{0xa9, 0x8f, 0xc4}},
	"mauve":  {color: rgb{0xc9, 0x8a, 0xa3}},
	"olive":  {color: rgb{0xa7, 0xb0, 0x6a}},
	"none":   {color: rgb{0x86, 0x7e, 0x76}},
}

// paintOf is a model's paint and its colour identity: the admin's own hex as
// it is (the identity is the hex), else its key's (the identity is the key).
// A key this srw does not know (a newer server) paints as none, as in the
// Cockpit. Models of one identity share one colour by design (a maker's
// default); only two identities that look alike call for letters.
func paintOf(custom *string, key string) (paint, string) {
	if custom != nil {
		if color, ok := parseHex(*custom); ok {
			return paint{color: color}, strings.ToLower(*custom)
		}
	}
	if known, ok := keyPaints[key]; ok {
		return known, key
	}
	return keyPaints["none"], "none"
}

func parseHex(text string) (rgb, bool) {
	if len(text) != 7 || text[0] != '#' {
		return rgb{}, false
	}
	value, err := strconv.ParseUint(text[1:], 16, 32)
	if err != nil {
		return rgb{}, false
	}
	return rgb{uint8(value >> 16), uint8(value >> 8), uint8(value)}, true
}

// sgr is the parameter of the escape that draws a paint at a depth, empty
// for the terminal's own foreground. Two paints that look the same at a
// depth have the same parameter.
func (p paint) sgr(depth colorDepth) string {
	if p.ink || depth == noColor {
		return ""
	}
	switch depth {
	case color24bit:
		return fmt.Sprintf("38;2;%d;%d;%d", p.color.r, p.color.g, p.color.b)
	case color256:
		return "38;5;" + strconv.Itoa(nearest256(p.color))
	}
	index := nearest16(p.color)
	if index < 8 {
		return strconv.Itoa(30 + index)
	}
	return strconv.Itoa(90 + index - 8)
}

// cubeLevels are the six steps of each channel in the xterm 256-colour cube.
var cubeLevels = [6]int{0, 95, 135, 175, 215, 255}

// nearest256 is the closest entry of the xterm cube (16–231) or its grey
// ramp (232–255). The first sixteen entries are left out: their real hues
// are the user's palette.
func nearest256(color rgb) int {
	level := func(value uint8) int {
		best := 0
		for index, step := range cubeLevels {
			if abs(int(value)-step) < abs(int(value)-cubeLevels[best]) {
				best = index
			}
		}
		return best
	}
	r, g, b := level(color.r), level(color.g), level(color.b)
	cube := rgb{uint8(cubeLevels[r]), uint8(cubeLevels[g]), uint8(cubeLevels[b])}
	average := (int(color.r) + int(color.g) + int(color.b)) / 3
	step := min(max((average-8+5)/10, 0), 23)
	grey := uint8(8 + 10*step)
	if distance(color, rgb{grey, grey, grey}) < distance(color, cube) {
		return 232 + step
	}
	return 16 + 36*r + 6*g + b
}

// ansi16 is xterm's default palette for the sixteen colours. A user's own
// palette differs, which is why sixteen colours always draw letters.
var ansi16 = [16]rgb{
	{0x00, 0x00, 0x00}, {0xcd, 0x00, 0x00}, {0x00, 0xcd, 0x00}, {0xcd, 0xcd, 0x00},
	{0x00, 0x00, 0xee}, {0xcd, 0x00, 0xcd}, {0x00, 0xcd, 0xcd}, {0xe5, 0xe5, 0xe5},
	{0x7f, 0x7f, 0x7f}, {0xff, 0x00, 0x00}, {0x00, 0xff, 0x00}, {0xff, 0xff, 0x00},
	{0x5c, 0x5c, 0xff}, {0xff, 0x00, 0xff}, {0x00, 0xff, 0xff}, {0xff, 0xff, 0xff},
}

func nearest16(color rgb) int {
	best := 0
	for index, candidate := range ansi16 {
		if distance(color, candidate) < distance(color, ansi16[best]) {
			best = index
		}
	}
	return best
}

// distance is the "redmean" approximation of how far apart two colours
// look: cheaper than CIELAB and close enough to pick a nearest entry.
func distance(a, b rgb) int {
	mean := (int(a.r) + int(b.r)) / 2
	dr, dg, db := int(a.r)-int(b.r), int(a.g)-int(b.g), int(a.b)-int(b.b)
	return ((512+mean)*dr*dr)>>8 + 4*dg*dg + ((767-mean)*db*db)>>8
}

func abs(value int) int {
	if value < 0 {
		return -value
	}
	return value
}
