package engine

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"strconv"
	"time"

	"github.com/sine-io/mini-k6/errext"
	"github.com/sine-io/mini-k6/internal/lib/consts"
	"github.com/sine-io/mini-k6/internal/lib/summary"
	"github.com/sine-io/mini-k6/lib"
	"github.com/sine-io/mini-k6/lib/netext"
	"github.com/sine-io/mini-k6/lib/netext/httpext"
	"github.com/sine-io/mini-k6/lib/types"
	"github.com/sine-io/mini-k6/metrics"
)

// goRunner runs one compiled HTTP operation per VU iteration.
type goRunner struct {
	method   string
	headers  http.Header
	body     []byte
	budget   *requestBudget
	target   httpext.URL
	pre      *lib.TestPreInitState
	options  lib.Options
	resolver netext.Resolver
	buffers  *lib.BufferPool
}

var _ lib.Runner = (*goRunner)(nil)

func newRunner(target string, pre *lib.TestPreInitState, opts lib.Options, request Request) (*goRunner, error) {
	url, err := httpext.NewURL(target, target)
	if err != nil {
		return nil, err
	}
	request, err = request.Normalize()
	if err != nil {
		return nil, err
	}
	headers := make(http.Header, len(request.Headers)+1)
	for name, value := range request.Headers {
		headers.Set(name, value)
	}
	dns := types.DefaultDNSConfig()
	return &goRunner{
		method:   request.Method,
		headers:  headers,
		body:     []byte(request.Body),
		target:   url,
		pre:      pre,
		options:  opts,
		resolver: netext.NewResolver(net.LookupIP, 5*time.Minute, dns.Select.DNSSelect, dns.Policy.DNSPolicy),
		buffers:  lib.NewBufferPool(),
	}, nil
}

func (r *goRunner) NewVU(
	ctx context.Context, id, globalID uint64, out chan<- metrics.SampleContainer,
) (lib.InitializedVU, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dialer := netext.NewDialer(net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}, r.resolver)
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         dialer.DialContext,
		ForceAttemptHTTP2:   true,
		DisableCompression:  true,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12, Renegotiation: tls.RenegotiateFreelyAsClient},
		MaxIdleConns:        int(r.options.Batch.Int64),
		MaxIdleConnsPerHost: int(r.options.BatchPerHost.Int64),
		DisableKeepAlives:   r.options.NoConnectionReuse.Bool,
	}
	runTags := r.pre.Registry.RootTagSet().WithTagsFromMap(r.options.RunTags)
	return &initializedVU{
		runner:    r,
		transport: transport,
		dialer:    dialer,
		runTags:   runTags,
		state: &lib.State{
			VUID:           id,
			VUIDGlobal:     globalID,
			Iteration:      -1,
			Logger:         r.pre.Logger,
			Options:        r.options,
			Dialer:         dialer,
			Transport:      transport,
			BufferPool:     r.buffers,
			Samples:        out,
			BuiltinMetrics: r.pre.BuiltinMetrics,
			Tags:           lib.NewVUStateTags(runTags),
		},
	}, nil
}

// The built-in scenario has no setup data, archive or custom summary.
func (*goRunner) MakeArchive() *lib.Archive                                      { return nil }
func (*goRunner) Setup(context.Context, chan<- metrics.SampleContainer) error    { return nil }
func (*goRunner) Teardown(context.Context, chan<- metrics.SampleContainer) error { return nil }
func (*goRunner) GetSetupData() []byte                                           { return nil }
func (*goRunner) SetSetupData([]byte)                                            {}
func (*goRunner) IsExecutable(fn string) bool                                    { return fn == consts.DefaultFn }
func (r *goRunner) GetOptions() lib.Options                                      { return r.options }
func (r *goRunner) SetOptions(options lib.Options) error {
	r.options = options
	return nil
}

func (*goRunner) HandleSummary(
	context.Context, *lib.LegacySummary, *summary.Summary, summary.Meta,
) (map[string]io.Reader, error) {
	return nil, nil
}

type initializedVU struct {
	state     *lib.State
	runner    *goRunner
	transport *http.Transport
	dialer    *netext.Dialer
	runTags   *metrics.TagSet
}

func (v *initializedVU) GetID() uint64 { return v.state.VUID }

func (v *initializedVU) Activate(params *lib.VUActivationParams) lib.ActiveVU {
	a := &activeVU{
		initializedVU: v, VUActivationParams: params, busy: make(chan struct{}, 1),
	}
	v.state.Tags.Modify(func(t *metrics.TagsAndMeta) {
		*t = metrics.TagsAndMeta{Tags: v.runTags.WithTagsFromMap(params.Tags)}
		enabled := v.state.Options.SystemTags
		t.SetSystemTagOrMetaIfEnabled(enabled, metrics.TagScenario, params.Scenario)
		t.SetSystemTagOrMetaIfEnabled(enabled, metrics.TagGroup, lib.RootGroupPath)
		t.SetSystemTagOrMetaIfEnabled(enabled, metrics.TagVU, strconv.FormatUint(v.GetID(), 10))
	})
	v.state.GetScenarioVUIter = func() uint64 { return uint64(v.state.Iteration) }
	v.state.GetScenarioLocalVUIter = func() uint64 { return a.localIteration }
	v.state.GetScenarioGlobalVUIter = func() uint64 { return a.globalIteration }
	context.AfterFunc(params.RunContext, func() {
		// Return the VU after its last request and all associated samples have finished.
		a.busy <- struct{}{}
		v.transport.CloseIdleConnections()
		if params.DeactivateCallback != nil {
			params.DeactivateCallback(v)
		}
	})
	return a
}

type activeVU struct {
	*initializedVU
	*lib.VUActivationParams
	busy            chan struct{}
	localIteration  uint64
	globalIteration uint64
}

func (u *activeVU) RunOnce() error {
	select {
	case <-u.RunContext.Done():
		return lib.ContextErr(u.RunContext) // we are done, return
	case u.busy <- struct{}{}:
		// nothing else can run now, and the VU cannot be deactivated
	}
	defer func() {
		<-u.busy // unlock deactivation again
	}()

	ctx := u.RunContext
	if err := ctx.Err(); err != nil {
		return err
	}
	if budget := u.runner.budget; budget != nil {
		if err := budget.start(ctx); err != nil {
			return err
		}
		defer budget.finish()
	}
	s := u.state
	s.Iteration++
	if next := u.GetNextIterationCounters; next != nil {
		u.localIteration, u.globalIteration = next()
	}
	if s.Options.SystemTags.Has(metrics.TagIter) {
		s.Tags.Modify(func(tags *metrics.TagsAndMeta) {
			tags.SetSystemTagOrMeta(metrics.TagIter, strconv.FormatInt(s.Iteration, 10))
		})
	}
	if s.CookieJar == nil || !s.Options.NoCookiesReset.Bool {
		jar, err := cookiejar.New(nil)
		if err != nil {
			return err
		}
		s.CookieJar = jar
	}

	start := time.Now()
	tags := s.Tags.GetCurrentValues()
	err := u.send(ctx, tags)
	end := time.Now()
	cancelErr := ctx.Err()
	s.Samples <- u.dialer.IOSamples(end, tags, s.BuiltinMetrics)
	if cancelErr != nil {
		return cancelErr
	}
	if err != nil {
		// Ordinary network failures are measured by httpext and return a response.
		// An adapter error means this iteration could not be executed as specified.
		s.Logger.WithError(err).Error("HTTP scenario failed")
		// A response status or transport error can contain local request data.
		// This reason is included in the node report sent to the controller.
		return &errext.InterruptError{Reason: "HTTP scenario could not execute the configured request"}
	}
	s.Samples <- iterationSamples(start, end, tags, s.BuiltinMetrics)
	return nil
}

// Extracted verbatim from k6 v2.4.0 internal/js/runner.go.
func iterationSamples(
	startTime, endTime time.Time, ctm metrics.TagsAndMeta, builtinMetrics *metrics.BuiltinMetrics,
) metrics.Samples {
	return metrics.Samples([]metrics.Sample{
		{
			TimeSeries: metrics.TimeSeries{
				Metric: builtinMetrics.IterationDuration,
				Tags:   ctm.Tags,
			},
			Time:     endTime,
			Metadata: ctm.Metadata,
			Value:    metrics.D(endTime.Sub(startTime)),
		},
		{
			TimeSeries: metrics.TimeSeries{
				Metric: builtinMetrics.Iterations,
				Tags:   ctm.Tags,
			},
			Time:     endTime,
			Metadata: ctm.Metadata,
			Value:    1,
		},
	})
}

func (v *initializedVU) send(ctx context.Context, tags metrics.TagsAndMeta) error {
	s := v.state
	r := v.runner
	req := &http.Request{Method: r.method, URL: r.target.GetURL(), Header: r.headers.Clone()}
	if _, configured := req.Header["User-Agent"]; !configured {
		req.Header.Set("User-Agent", s.Options.UserAgent.String)
	}
	var body *bytes.Buffer
	if len(r.body) != 0 {
		body = bytes.NewBuffer(r.body)
	}
	httpext.SetRequestCookies(req, s.CookieJar, nil)
	responseType := httpext.ResponseTypeText
	if s.Options.DiscardResponseBodies.Bool {
		responseType = httpext.ResponseTypeNone
	}
	_, err := httpext.MakeRequest(ctx, s, &httpext.ParsedHTTPRequest{
		Req:              req,
		URL:              &r.target,
		Body:             body,
		Timeout:          60 * time.Second,
		Redirects:        s.Options.MaxRedirects,
		ActiveJar:        s.CookieJar,
		ResponseType:     responseType,
		TagsAndMeta:      tags,
		ResponseCallback: func(status int) bool { return status >= 200 && status < 400 },
	})
	return err
}
