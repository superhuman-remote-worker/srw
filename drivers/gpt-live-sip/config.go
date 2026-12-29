package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const driverName = "srw.gpt-live-sip/v1"
const maxJSON = 1024 * 1024

var identityShape = regexp.MustCompile(`\Asdi_[0-9A-Za-z]{49}\z`)
var leaseShape = regexp.MustCompile(`\Ascl_[0-9A-Za-z]{49}\z`)
var controlShape = regexp.MustCompile(`\A[A-Za-z0-9_-]{32,}\z`)

// Greeting timing (README, implementation choices). The greeting waits for session.started
// and, for a model that needs it (greetingDelayFor), a settle delay after accept;
// the start wait bounds that gate when the sideband missed session.started. One
// re-prompt follows a silent voice.
const (
	defaultGreetingDelay     = 1500 * time.Millisecond
	defaultGreetingRetry     = 2500 * time.Millisecond
	defaultGreetingStartWait = 4 * time.Second
)

// The quiet-line nudge (README, implementation choices): after this much
// quiet with no request open, the handoff's idle instruction goes out, at most
// defaultIdleNudgeMax times until the caller speaks again.
const (
	defaultIdleNudge    = 8 * time.Second
	defaultIdleNudgeMax = 2
)

// A page talk always ends after silence, after this long on a line without
// idle_hangup_s: a page that vanished tells nobody.
const pageIdleHangup = 60 * time.Second

type limits struct {
	MaxDuration int `json:"max_duration_s"`
	Fallback    int `json:"no_job_fallback_s"`
}
type connectorConfig struct {
	Model          string `json:"model"`
	MaxDuration    *int   `json:"max_duration_s"`
	Fallback       *int   `json:"no_job_fallback_s"`
	TransferTarget string `json:"transfer_target"`
	APIHost        string `json:"api_host"`
	APIPort        int    `json:"api_port"`
	GreetingDelay  *int   `json:"greeting_delay_ms"`
	GreetingRetry  *int   `json:"greeting_retry_ms"`
	IdleNudge      *int   `json:"idle_nudge_ms"`
	IdleNudgeMax   *int   `json:"idle_nudge_max"`
	IdleHangup     *int   `json:"idle_hangup_s"`
}

// greetingDelayFor is the settle delay of a line that sets none. gpt-live-1 and
// its dated snapshots need it: they stay silent until they are told to speak, and
// take a greeting that comes too early as context. gpt-live-1.2 begins by itself,
// so a greeting that comes later makes it begin again. A voice of SRW's gateway
// speaks the greeting as soon as it gets it.
func greetingDelayFor(model string) time.Duration {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(model))+"-", "gpt-live-1-") {
		return defaultGreetingDelay
	}
	return 0
}

type requestFile struct {
	ProtocolVersion string `json:"protocol_version"`
	Plane           string `json:"plane"`
	Driver          string `json:"driver"`
	Connector       struct {
		ID     string          `json:"id"`
		Config connectorConfig `json:"config"`
	} `json:"connector"`
	Service struct {
		Port int `json:"port"`
	} `json:"service"`
	Exchange struct {
		URL          string `json:"url"`
		IdentityFile string `json:"identity_file"`
	} `json:"exchange"`
	Control struct {
		Token string `json:"token"`
	} `json:"control"`
}
type config struct {
	connectorID, exchangeURL, identity, controlToken, port, transferTarget string
	limits                                                                 limits
	// Zero values greet as soon as a sideband is attached, with no re-prompt.
	// parseConfig always sets the defaults above.
	greetingDelay, greetingRetry, greetingStartWait time.Duration
	// The line sets no delay of its own: greetingDelayFor decides per call.
	greetingDelayByModel bool
	// Zero turns the quiet-line nudge off (the test default).
	idleNudge    time.Duration
	idleNudgeMax int
	// Zero, the default, never ends a phone call because the line is quiet
	// (a page talk: pageIdleHangup).
	idleHangup time.Duration
}

func loadConfig(getenv func(string) string) (*config, error) {
	path := getenv("SRW_REQUEST_FILE")
	if path == "" {
		path = "/run/srw/request.json"
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("cannot read request file")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxJSON+1))
	if err != nil || len(raw) > maxJSON {
		return nil, errors.New("request file is unreadable or too large")
	}
	var r requestFile
	if json.Unmarshal(raw, &r) != nil {
		return nil, errors.New("request file must be a JSON object")
	}
	if v := getenv("SRW_EXCHANGE_URL"); v != "" {
		r.Exchange.URL = v
	}
	if v := getenv("SRW_DRIVER_PORT"); v != "" {
		r.Service.Port, err = strconv.Atoi(v)
		if err != nil {
			return nil, errors.New("invalid driver port")
		}
	}
	ip := getenv("SRW_DRIVER_IDENTITY_FILE")
	if ip == "" {
		ip = r.Exchange.IdentityFile
	}
	if ip == "" {
		ip = "/run/srw/identity"
	}
	identity, err := os.ReadFile(ip)
	if err != nil {
		return nil, errors.New("cannot read identity file")
	}
	return parseConfig(r, strings.TrimSpace(string(identity)))
}
func parseConfig(r requestFile, identity string) (*config, error) {
	if !regexp.MustCompile(`\A1\.[0-9]+\z`).MatchString(r.ProtocolVersion) {
		return nil, errors.New("unsupported protocol_version: expected 1.x")
	}
	if r.Plane != "service" {
		return nil, errors.New("plane must be service")
	}
	if r.Driver != driverName {
		return nil, errors.New("driver must be srw.gpt-live-sip/v1")
	}
	if strings.TrimSpace(r.Connector.ID) == "" {
		return nil, errors.New("connector id is required")
	}
	u, err := url.Parse(r.Exchange.URL)
	if err != nil || u.Scheme != "http" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("exchange URL must be http://host")
	}
	if !identityShape.MatchString(identity) {
		return nil, errors.New("identity file holds no sdi_ driver identity")
	}
	if !controlShape.MatchString(r.Control.Token) {
		return nil, errors.New("control.token must be base64url and at least 32 characters")
	}
	if r.Service.Port < 1 || r.Service.Port > 65535 {
		return nil, errors.New("service port must be 1..65535")
	}
	l := limits{900, 8}
	if r.Connector.Config.MaxDuration != nil {
		l.MaxDuration = *r.Connector.Config.MaxDuration
	}
	if r.Connector.Config.Fallback != nil {
		l.Fallback = *r.Connector.Config.Fallback
	}
	if !l.valid() {
		return nil, errors.New("invalid connector limits: duration 60..14400, fallback 1..120")
	}
	delay, retry := time.Duration(0), defaultGreetingRetry
	if v := r.Connector.Config.GreetingDelay; v != nil {
		if *v < 0 || *v > 10000 {
			return nil, errors.New("greeting_delay_ms must be 0..10000")
		}
		delay = time.Duration(*v) * time.Millisecond
	}
	if v := r.Connector.Config.GreetingRetry; v != nil {
		if *v < 0 || *v > 30000 {
			return nil, errors.New("greeting_retry_ms must be 0..30000")
		}
		retry = time.Duration(*v) * time.Millisecond
	}
	idle, idleMax := defaultIdleNudge, defaultIdleNudgeMax
	if v := r.Connector.Config.IdleNudge; v != nil {
		if *v < 0 || *v > 30000 {
			return nil, errors.New("idle_nudge_ms must be 0..30000")
		}
		idle = time.Duration(*v) * time.Millisecond
	}
	if v := r.Connector.Config.IdleNudgeMax; v != nil {
		if *v < 0 || *v > 5 {
			return nil, errors.New("idle_nudge_max must be 0..5")
		}
		idleMax = *v
	}
	hangup := time.Duration(0)
	if v := r.Connector.Config.IdleHangup; v != nil {
		if *v < 0 || *v > 600 {
			return nil, errors.New("idle_hangup_s must be 0..600")
		}
		hangup = time.Duration(*v) * time.Second
	}
	return &config{connectorID: r.Connector.ID, exchangeURL: strings.TrimRight(r.Exchange.URL, "/"), identity: identity, controlToken: r.Control.Token, port: strconv.Itoa(r.Service.Port), transferTarget: r.Connector.Config.TransferTarget, limits: l, greetingDelay: delay, greetingDelayByModel: r.Connector.Config.GreetingDelay == nil, greetingRetry: retry, greetingStartWait: defaultGreetingStartWait, idleNudge: idle, idleNudgeMax: idleMax, idleHangup: hangup}, nil
}
func (l limits) valid() bool {
	return l.MaxDuration >= 60 && l.MaxDuration <= 14400 && l.Fallback >= 1 && l.Fallback <= 120
}
