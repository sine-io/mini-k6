package fleet

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strconv"

	"github.com/sine-io/mini-k6/engine"
)

// ScenarioInfo is the only portion of a named HTTP request advertised to sun.
type ScenarioInfo struct {
	Version     string `json:"version"`
	Fingerprint string `json:"fingerprint"`
}

type workerScenario struct {
	info    ScenarioInfo
	url     string
	request engine.Request
}

type scenarioDefinition struct {
	Version string            `json:"version"`
	URL     string            `json:"url"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers"`
	Body    json.RawMessage   `json:"body"`
}

var scenarioLabel = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)

func validScenarioLabel(s string) bool { return scenarioLabel.MatchString(s) }

func loadWorkerScenarios(target, path string) (map[string]workerScenario, error) {
	var file struct {
		Scenarios map[string]scenarioDefinition `json:"scenarios"`
	}
	if path != "" {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		dec := json.NewDecoder(f)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&file); err != nil {
			return nil, fmt.Errorf("invalid scenarios file: %w", err)
		}
		if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
			return nil, errors.New("expected exactly one scenarios document")
		}
		if len(file.Scenarios) == 0 {
			return nil, errors.New("scenarios file requires at least one named scenario")
		}
	}
	if _, ok := file.Scenarios["default"]; ok {
		return nil, errors.New("scenario name default is reserved for --target")
	}
	if file.Scenarios == nil {
		file.Scenarios = make(map[string]scenarioDefinition)
	}
	if target != "" {
		file.Scenarios["default"] = scenarioDefinition{URL: target, Version: "1"}
	}
	if len(file.Scenarios) == 0 || len(file.Scenarios) > 64 {
		return nil, errors.New("configure between 1 and 64 local scenarios using --target or --scenarios")
	}
	scenarios := make(map[string]workerScenario, len(file.Scenarios))
	for name, definition := range file.Scenarios {
		if !validScenarioLabel(name) || !validScenarioLabel(definition.Version) {
			return nil, errors.New("scenario name and version require 1–64 letters, digits, dots, hyphens or underscores, starting with a letter or digit")
		}
		scenario, err := definition.compile()
		if err != nil {
			return nil, fmt.Errorf("scenario %q: %w", name, err)
		}
		if name == "default" {
			// --target has always meant one fixed GET. Preserve its fleet/1 identity.
			scenario.info.Fingerprint = fmt.Sprintf("%x", sha256.Sum256([]byte(target)))
		}
		scenarios[name] = scenario
	}
	return scenarios, nil
}

func (d scenarioDefinition) compile() (workerScenario, error) {
	u, err := url.Parse(d.URL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return workerScenario{}, errors.New("worker target must be a local operator-selected absolute HTTP(S) URL")
	}
	if port := u.Port(); port != "" {
		if _, err := strconv.ParseUint(port, 10, 16); err != nil {
			return workerScenario{}, errors.New("target port out of range")
		}
	}
	var body bytes.Buffer
	if len(d.Body) > 0 {
		if err := json.Compact(&body, d.Body); err != nil {
			return workerScenario{}, fmt.Errorf("invalid JSON body: %w", err)
		}
	}
	request, err := (engine.Request{Method: d.Method, Headers: d.Headers, Body: body.String()}).Normalize()
	if err != nil {
		return workerScenario{}, err
	}
	// encoding/json sorts header map keys. Hash the exact request used by the runner.
	encoded, err := json.Marshal(struct {
		URL     string         `json:"url"`
		Request engine.Request `json:"request"`
	}{d.URL, request})
	if err != nil {
		return workerScenario{}, err
	}
	return workerScenario{url: d.URL, request: request, info: ScenarioInfo{
		Version: d.Version, Fingerprint: fmt.Sprintf("%x", sha256.Sum256(encoded)),
	}}, nil
}

func resolveWorkerScenario(scenarios map[string]workerScenario, cmd Command) (workerScenario, error) {
	name := cmd.Scenario
	if name == "" {
		name = "default"
	}
	s, ok := scenarios[name]
	if !ok {
		return workerScenario{}, errors.New("requested scenario is not configured on worker")
	}
	// Legacy controllers send no identity for the operator's --target GET.
	if cmd.Scenario == "" && cmd.ScenarioVersion == "" && cmd.ScenarioFingerprint == "" {
		return s, nil
	}
	if s.info.Version != cmd.ScenarioVersion || s.info.Fingerprint != cmd.ScenarioFingerprint {
		return workerScenario{}, errors.New("requested scenario version or fingerprint differs from local configuration")
	}
	return s, nil
}
