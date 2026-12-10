package plugins

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"

	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/manifest"
	"github.com/outflareai/outflare/engine/internal/netguard"
	"github.com/outflareai/outflare/sdk/connectorplugin"
)

const maxMessage = 16 << 20

type Runtime struct {
	engine  wazero.Runtime
	http    *http.Client
	slots   chan struct{}
	mu      sync.Mutex
	modules map[string]wazero.CompiledModule
}

func NewRuntime(ctx context.Context) (*Runtime, error) {
	r := &Runtime{
		engine: wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfigInterpreter().
			WithMemoryLimitPages(1024).WithCloseOnContextDone(true).WithDebugInfoEnabled(false)),
		http: netguard.Client(25 * time.Second), slots: make(chan struct{}, 4),
		modules: map[string]wazero.CompiledModule{},
	}
	r.http.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if _, err := wasi_snapshot_preview1.Instantiate(ctx, r.engine); err != nil {
		r.Close(ctx)
		return nil, err
	}
	_, err := r.engine.NewHostModuleBuilder("outflare_v1").
		NewFunctionBuilder().WithFunc(exchange).Export("exchange").
		NewFunctionBuilder().WithFunc(read).Export("read").Instantiate(ctx)
	if err != nil {
		r.Close(ctx)
		return nil, err
	}
	return r, nil
}

func (r *Runtime) Close(ctx context.Context) error { return r.engine.Close(ctx) }

func (r *Runtime) compile(ctx context.Context, p *Package) (wazero.CompiledModule, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m := r.modules[p.Digest]; m != nil {
		return m, nil
	}
	m, err := r.engine.CompileModule(ctx, p.wasm)
	if err != nil {
		return nil, invalid("invalid WebAssembly module")
	}
	for _, name := range p.Interfaces {
		if len(connectors.PluginMethods(name)) == 0 {
			m.Close(ctx)
			return nil, invalid("unknown connector interface")
		}
	}
	if len(m.ImportedMemories()) != 0 {
		m.Close(ctx)
		return nil, invalid("imported memory is forbidden")
	}
	for _, f := range m.ImportedFunctions() {
		from, name, _ := f.Import()
		if from == "wasi_snapshot_preview1" || from == "outflare_v1" && (name == "exchange" || name == "read") {
			continue
		}
		m.Close(ctx)
		return nil, invalid("unsupported WebAssembly import")
	}
	if len(r.modules) < 32 {
		r.modules[p.Digest] = m
		return m, nil
	}
	return m, nil
}

func (r *Runtime) release(ctx context.Context, m wazero.CompiledModule, digest string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.modules[digest] != m {
		m.Close(ctx)
	}
}

type callKey struct{}

type callState struct {
	packageInfo *Package
	http        *http.Client
	callbacks   map[string]any
	output      []byte
	remaining   int
	readOnly    bool
	offline     bool
}

func exchange(ctx context.Context, mod api.Module, ptr, size uint32) uint32 {
	state, _ := ctx.Value(callKey{}).(*callState)
	if state == nil || size > maxMessage || state.remaining <= 0 {
		return 0
	}
	state.remaining--
	b, ok := mod.Memory().Read(ptr, size)
	if !ok {
		return 0
	}
	var in connectorplugin.HostRequest
	if json.Unmarshal(b, &in) != nil {
		return 0
	}
	var out connectorplugin.HostResponse
	if in.Callback != "" {
		out.Result = callback(ctx, state.callbacks[in.Callback], in.Args)
	} else {
		out = state.request(ctx, in)
	}
	state.output, _ = json.Marshal(out)
	if len(state.output) > maxMessage {
		state.output = nil
	}
	return uint32(len(state.output))
}

func read(ctx context.Context, mod api.Module, ptr, size uint32) uint32 {
	state, _ := ctx.Value(callKey{}).(*callState)
	if state == nil || uint32(len(state.output)) > size || !mod.Memory().Write(ptr, state.output) {
		return 0
	}
	n := len(state.output)
	state.output = nil
	return uint32(n)
}

func callback(ctx context.Context, fn any, args []json.RawMessage) (out connectorplugin.Result) {
	out.Error = "invalid"
	if fn == nil {
		return out
	}
	f := reflect.ValueOf(fn)
	if f.Kind() != reflect.Func || f.IsNil() {
		return out
	}
	params := []reflect.Value{}
	i := 0
	for j := 0; j < f.Type().NumIn(); j++ {
		t := f.Type().In(j)
		if t == reflect.TypeFor[context.Context]() {
			params = append(params, reflect.ValueOf(ctx))
			continue
		}
		if i >= len(args) {
			return out
		}
		v := reflect.New(t)
		if json.Unmarshal(args[i], v.Interface()) != nil {
			return out
		}
		params = append(params, v.Elem())
		i++
	}
	if i != len(args) {
		return out
	}
	out.Error = ""
	for _, v := range f.Call(params) {
		if v.Type() == reflect.TypeFor[error]() {
			if !v.IsNil() {
				return connectorplugin.Result{Error: "unavailable"}
			}
			continue
		}
		b, err := connectors.MarshalPluginCallbackResult(v.Interface())
		if err != nil {
			return connectorplugin.Result{Error: "invalid"}
		}
		out.Values = append(out.Values, b)
	}
	return out
}

func (s *callState) request(ctx context.Context, in connectorplugin.HostRequest) connectorplugin.HostResponse {
	fail := func(code string) connectorplugin.HostResponse {
		return connectorplugin.HostResponse{Result: connectorplugin.Result{Error: code}}
	}
	if s.offline {
		return fail("invalid")
	}
	u, err := publicURL(in.URL)
	if err != nil || !slices.Contains(s.packageInfo.Hosts, u.Host) ||
		!slices.Contains([]string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"}, in.Method) ||
		s.readOnly && in.Method != "GET" && in.Method != "HEAD" {
		return fail("invalid")
	}
	req, err := http.NewRequestWithContext(ctx, in.Method, u.String(), bytes.NewReader(in.Body))
	if err != nil {
		return fail("invalid")
	}
	for k, values := range in.Headers {
		switch http.CanonicalHeaderKey(k) {
		case "Host", "Connection", "Proxy-Authorization", "Content-Length", "Transfer-Encoding", "Upgrade", "Cookie":
			return fail("invalid")
		}
		for _, v := range values {
			req.Header.Add(k, v)
		}
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return fail("unavailable")
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxMessage/2+1))
	if err != nil || len(b) > maxMessage/2 {
		return fail("unavailable")
	}
	return connectorplugin.HostResponse{Status: resp.StatusCode, Headers: resp.Header, Body: b}
}

type wasmConnector struct {
	r     *Runtime
	p     *Package
	admit func(context.Context) error
}

func (w *wasmConnector) PluginVersion() string { return w.p.Digest }

func (w *wasmConnector) AllowsSignInURL(raw string) bool {
	u, err := publicURL(raw)
	return err == nil && slices.Contains(w.p.Hosts, u.Host)
}

func (w *wasmConnector) Definition() connectors.Definition { return w.p.Definition() }
func (w *wasmConnector) PluginSupports(name string) bool {
	implementers := connectors.PluginImplementers(name)
	return slices.ContainsFunc(w.p.Interfaces, func(i string) bool { return slices.Contains(implementers, i) })
}

func (w *wasmConnector) Test(ctx context.Context, _ *connectors.Client, creds connectors.Creds) (out connectors.Account, err error) {
	err = w.PluginInvoke(ctx, "Connector.Test", []any{creds}, nil, []any{&out})
	if err != nil {
		return connectors.Account{}, err
	}
	if w.PluginSupports("AccountSignIn") || w.PluginSupports("AccountSignInOAuth1") {
		if out.Details == nil {
			out.Details = map[string]string{}
		}
		out.Details["signer"] = "sign_in_required"
	}
	return CheckedAccount(out, w.p.Fields, creds)
}

func (w *wasmConnector) PluginInvoke(ctx context.Context, method string, args []any, callbacks map[string]any, values []any) error {

	before := func(err error) error {
		if method == "MediaGenerator.StartMedia" {
			return errors.Join(err, connectors.ErrPluginNotDispatched)
		}
		return err
	}
	r := w.r
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	select {
	case r.slots <- struct{}{}:
		defer func() { <-r.slots }()
	case <-ctx.Done():
		return before(connectors.Errf(connectors.ErrUnavailable, "connector plugin is busy"))
	}
	wire := connectorplugin.Invocation{Method: method, Args: make([]json.RawMessage, len(args))}
	for i, a := range args {
		var err error
		wire.Args[i], err = json.Marshal(a)
		if err != nil {
			return before(connectors.Errf(connectors.ErrInvalid, "could not encode plugin input"))
		}
	}
	in, err := json.Marshal(wire)
	if err != nil || len(in) > maxMessage {
		return before(connectors.Errf(connectors.ErrInvalid, "plugin input is too large"))
	}
	if w.admit != nil {
		if err := w.admit(ctx); err != nil {
			return before(err)
		}
	}
	result, err := w.run(ctx, method, in, callbacks)
	if err != nil {
		return err
	}
	if result.Error != "" {
		switch result.Error {
		case "auth":
			return connectors.Errf(connectors.ErrAuth, "the plugin's provider rejected the credentials")
		case "quota":
			return connectors.Errf(connectors.ErrQuota, "the plugin's provider reached its limit")
		case "invalid":
			return connectors.Errf(connectors.ErrInvalid, "the plugin rejected the input")
		default:
			return connectors.Errf(connectors.ErrUnavailable, "the plugin's provider is unavailable")
		}
	}
	return connectors.DecodePluginResult(result.Values, values)
}

func (w *wasmConnector) run(ctx context.Context, method string, in []byte, callbacks map[string]any) (connectorplugin.Result, error) {
	return w.runWithHTTP(ctx, method, in, callbacks, w.r.http)
}

func (w *wasmConnector) runWithHTTP(ctx context.Context, method string, in []byte, callbacks map[string]any, client *http.Client) (out connectorplugin.Result, err error) {
	errFailed := connectors.Errf(connectors.ErrUnavailable, "connector plugin failed to run")
	comp, err := w.r.compile(ctx, w.p)
	if err != nil {
		return out, err
	}
	defer w.r.release(context.Background(), comp, w.p.Digest)
	mod, err := w.r.engine.InstantiateModule(ctx, comp, wazero.NewModuleConfig().WithName("").
		WithStartFunctions("_initialize").WithRandSource(rand.Reader).WithSysWalltime().WithSysNanotime())
	if err != nil {
		return out, errFailed
	}
	defer mod.Close(context.Background())
	memory := mod.ExportedMemory("memory")
	alloc, invoke := mod.ExportedFunction("outflare_alloc"), mod.ExportedFunction("outflare_invoke")
	if memory == nil || alloc == nil || invoke == nil {
		return out, errFailed
	}
	addr, err := alloc.Call(ctx, uint64(len(in)))
	if err != nil || len(addr) != 1 || !memory.Write(uint32(addr[0]), in) {
		return out, errFailed
	}
	ctx = context.WithValue(ctx, callKey{}, &callState{
		packageInfo: w.p, http: client, callbacks: callbacks, remaining: 100, readOnly: method == "Connector.Test" || strings.HasPrefix(method, "Operation."),
		offline: localOnlyMethod(method),
	})
	got, err := invoke.Call(ctx, addr[0], uint64(len(in)))
	if err != nil || len(got) != 1 {
		return out, errFailed
	}
	ptr, size := uint32(got[0]>>32), uint32(got[0])
	if size > maxMessage {
		return out, errFailed
	}
	b, ok := memory.Read(ptr, size)
	if !ok || json.Unmarshal(b, &out) != nil {
		return out, errFailed
	}
	return out, nil
}

func localOnlyMethod(method string) bool {
	return method == "PersonRevealer.ParsePeople" || strings.HasPrefix(method, "Hooked.") || method == "WebhookVendor.ParseWebhook" ||
		method == "AccountSignIn.SignInURL" || method == "AccountSignInPKCE.SignInURLPKCE"
}

type fixture struct {
	Input  connectorplugin.Invocation `json:"input"`
	Expect connectorplugin.Result     `json:"expect"`
	HTTP   []fixtureHTTP              `json:"http,omitempty"`
}
type fixtureHTTP struct {
	Method string `json:"method"`
	URL    string `json:"url"`
	Status int    `json:"status"`
	Body   string `json:"body"`
}

type fixtureTransport struct{ steps []fixtureHTTP }

func (t *fixtureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if len(t.steps) == 0 {
		return nil, errors.New("unexpected fixture request")
	}
	f := t.steps[0]
	t.steps = t.steps[1:]
	if r.Method != f.Method || r.URL.String() != f.URL {
		return nil, errors.New("fixture request mismatch")
	}
	return &http.Response{StatusCode: f.Status, Header: http.Header{}, Body: io.NopCloser(bytes.NewBufferString(f.Body))}, nil
}

func (r *Runtime) Check(ctx context.Context, p *Package) error {
	if len(p.manifest) > 0 {
		m, err := manifest.Parse(p.manifest)
		if err != nil {
			return invalid("invalid connector manifest")
		}
		c, err := manifest.New(m, nilForPublisher(m))
		if err != nil {
			return invalid("invalid connector manifest")
		}
		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if len(manifest.RunCases(ctx, c, p.legacyCases)) > 0 {
			return invalid("declarative connector fixtures did not match")
		}
		return nil
	}
	var tests []fixture
	if json.Unmarshal(p.fixtures, &tests) != nil || len(tests) == 0 || len(tests) > 300 {
		return invalid("invalid tests.json")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	select {
	case r.slots <- struct{}{}:
		defer func() { <-r.slots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	required := map[string]bool{"Connector.Test": true}
	for _, op := range p.Operations {
		if _, err := schema(op.Input); err != nil {
			return err
		}
		if _, err := schema(op.Output); err != nil {
			return err
		}
		required["Operation."+op.ID] = true
	}
	seen := map[string]bool{}
	for _, i := range p.Interfaces {
		if seen[i] {
			return invalid("duplicate connector interface")
		}
		seen[i] = true
		methods := connectors.PluginMethods(i)
		if len(methods) == 0 {
			return invalid("unknown connector interface")
		}
		for _, method := range methods {
			required[method] = true
		}
	}
	x := &wasmConnector{r: r, p: p}
	for i, test := range tests {
		in, _ := json.Marshal(test.Input)
		t := &fixtureTransport{steps: append([]fixtureHTTP(nil), test.HTTP...)}
		got, err := x.runWithHTTP(ctx, test.Input.Method, in, nil, &http.Client{Transport: t, CheckRedirect: r.http.CheckRedirect})
		if err != nil || len(t.steps) != 0 || !sameResult(got, test.Expect) {
			return invalid("fixture " + strconv.Itoa(i+1) + " did not match")
		}
		delete(required, test.Input.Method)
	}
	if len(required) != 0 {
		return invalid("tests.json needs a case for each declared method")
	}
	return nil
}

func sameResult(a, b connectorplugin.Result) bool {
	if a.Error != b.Error || len(a.Values) != len(b.Values) {
		return false
	}
	for i, av := range a.Values {
		var x, y any
		if json.Unmarshal(av, &x) != nil || json.Unmarshal(b.Values[i], &y) != nil || !reflect.DeepEqual(x, y) {
			return false
		}
	}
	return true
}

type declarative struct {
	*manifest.Connector
	p     *Package
	c     *connectors.Client
	admit func(context.Context) error
}

func (d *declarative) Definition() connectors.Definition { return d.p.Definition() }
func (d *declarative) Test(ctx context.Context, _ *connectors.Client, creds connectors.Creds) (connectors.Account, error) {
	if err := d.admit(ctx); err != nil {
		return connectors.Account{}, err
	}
	account, err := d.Connector.Test(ctx, d.c, creds)
	if err != nil {
		return connectors.Account{}, declarativeProviderError(err)
	}
	return CheckedAccount(account, d.p.Fields, creds)
}

func (d *declarative) Verify(ctx context.Context, _ *connectors.Client, creds connectors.Creds, email string) (connectors.Verification, error) {
	if err := d.admit(ctx); err != nil {
		return connectors.Verification{}, err
	}
	result, err := d.Connector.Verify(ctx, d.c, creds, email)
	return result, declarativeProviderError(err)
}
func (d *declarative) ScoreIP(ctx context.Context, _ *connectors.Client, creds connectors.Creds, ip, userAgent string) (connectors.IPScore, error) {
	if err := d.admit(ctx); err != nil {
		return connectors.IPScore{}, err
	}
	result, err := d.Connector.ScoreIP(ctx, d.c, creds, ip, userAgent)
	return result, declarativeProviderError(err)
}

// Declarative error messages can come straight from provider responses.
// Return the classification without exposing the body or request URL.
func declarativeProviderError(err error) error {
	if err == nil {
		return nil
	}
	kind := connectors.KindOf(err)
	switch kind {
	case connectors.ErrAuth:
		return connectors.Errf(kind, "the plugin's provider rejected the credentials")
	case connectors.ErrQuota:
		return connectors.Errf(kind, "the plugin's provider reached its limit")
	case connectors.ErrInvalid:
		return connectors.Errf(kind, "the plugin's provider rejected the request")
	default:
		return connectors.Errf(kind, "the plugin's provider is unavailable")
	}
}

func (r *Runtime) connector(p *Package, admit func(context.Context) error) (connectors.Connector, error) {
	if len(p.manifest) == 0 {
		return &wasmConnector{r: r, p: p, admit: admit}, nil
	}
	m, err := manifest.Parse(p.manifest)
	if err != nil {
		return nil, fmt.Errorf("stored plugin manifest: %w", err)
	}
	x, err := manifest.New(m, nilForPublisher(m))
	if err != nil {
		return nil, err
	}
	return &declarative{Connector: x, p: p, c: &connectors.Client{HTTP: r.http}, admit: admit}, nil
}

// CheckedAccount rejects credentials in public metadata before connect, re-test
// or OAuth sign-in can expose the provider's response as a connection name or account.
func CheckedAccount(account connectors.Account, fields []connectors.Field, credentials ...connectors.Creds) (connectors.Account, error) {
	values := []string{account.ID, account.Name, account.Email}
	if account.Credits != nil {
		values = append(values, strconv.FormatFloat(*account.Credits, 'f', -1, 64))
	}
	for k, v := range account.Details {
		values = append(values, k, v)
	}
	for _, creds := range credentials {
		for key, secret := range creds {
			if secret == "" || slices.ContainsFunc(fields, func(f connectors.Field) bool { return f.Name == key && !f.Secret }) {
				continue
			}
			for _, value := range values {
				if value == secret || len(secret) >= 6 && strings.Contains(value, secret) {
					return connectors.Account{}, connectors.Errf(connectors.ErrInvalid, "the plugin returned credentials in its account details")
				}
			}
		}
	}
	return account, nil
}

func containsCredential(data []byte, creds connectors.Creds) bool {
	for _, value := range creds {
		if len(value) < 6 {
			continue
		}
		wire, err := json.Marshal(value)
		if err == nil && bytes.Contains(data, wire[1:len(wire)-1]) {
			return true
		}
	}
	return false
}
