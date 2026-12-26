// freeconf — sync tested free configs into the s-ui panel.
//
// Phase-2 of the free-config integration plan (see README-freeconf-plan.md):
// the same reconcile the Python script does, but built inside this repository
// so it reuses the panel's own link converter (util.GetOutbound) and gains
// every protocol the panel supports, with zero edits to upstream files (which
// keeps rebasing on upstream/master conflict-free).
//
// Pipeline: fetch subscription -> convert each link -> test each with a real
// sing-box process -> keep healthy ones -> reconcile the panel's fr-* outbound
// list through the panel APIv2 (Token header): create missing, delete dead ones
// from earlier rounds, optionally maintain the fr-urltest group.
//
// Usage:
//
//	freeconf -token <panel-token> [-panel http://127.0.0.1:8095/app]
//	         [-src <sub url|file>] [-workers 12] [-urltest] [-dry-run]
package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/alireza0/s-ui/util"
)

var (
	srcFlag      = flag.String("src", "https://raw.githubusercontent.com/barry-far/V2ray-Config/refs/heads/main/Sub1.txt", "subscription URL or local file")
	panelFlag    = flag.String("panel", "http://127.0.0.1:8095/app", "panel base URL (with web path, e.g. /app)")
	tokenFlag    = flag.String("token", "", "panel API token (Token header)")
	prefixFlag   = flag.String("prefix", "fr-", "tag prefix that marks managed outbounds")
	outFlag      = flag.String("out", "working.txt", "output file with working config lines")
	workersFlag  = flag.Int("workers", 12, "concurrent sing-box tests")
	timeoutFlag  = flag.Duration("timeout", 8*time.Second, "per-request test timeout")
	urltestFlag  = flag.Bool("urltest", false, "maintain an urltest group over all managed tags")
	dryRunFlag   = flag.Bool("dry-run", false, "report only, change nothing")
	maxFlag      = flag.Int("max-outbounds", 100, "refuse to create more than this many outbounds")
	sbinFlag     = flag.String("singbox", "sing-box", "sing-box binary")
	testURLsFlag = flag.String("test-urls", "http://cp.cloudflare.com/generate_204,http://www.gstatic.com/generate_204", "comma-separated test URLs")
)

type entry struct {
	link   string
	ob     map[string]interface{}
	remark string
}

type testResult struct {
	entry
	latency int
	err     error
}

func main() {
	flag.Parse()
	if *tokenFlag == "" {
		if b, err := os.ReadFile("/home/pi/.config/sui-sync/token"); err == nil {
			*tokenFlag = strings.TrimSpace(string(b))
		}
	}
	if *tokenFlag == "" {
		fatal("no panel token (-token or /home/pi/.config/sui-sync/token)")
	}

	raw, err := loadSource(*srcFlag)
	if err != nil {
		fatal("load source: %v", err)
	}
	links := parseLinks(raw)
	fmt.Printf("parsed %d configs from source\n", len(links))

	// convert + dedupe by server:port
	var entries []entry
	seen := map[string]bool{}
	for _, link := range links {
		obMap, remark, err := util.GetOutbound(link, 0)
		if err != nil || obMap == nil || len(*obMap) == 0 {
			continue
		}
		ob := *obMap
		sv, _ := ob["server"].(string)
		sp, _ := ob["server_port"].(float64)
		key := sv + ":" + strconv.Itoa(int(sp))
		if seen[key] {
			continue
		}
		seen[key] = true
		entries = append(entries, entry{link: link, ob: ob, remark: remark})
	}
	fmt.Printf("converted %d unique configs\n", len(entries))
	if len(entries) > *maxFlag {
		fatal("%d configs exceed -max-outbounds %d", len(entries), *maxFlag)
	}

	// test concurrently, one sing-box process per config
	jobs := make(chan entry, len(entries))
	results := make([]testResult, len(entries))
	var wg sync.WaitGroup
	for w := 0; w < *workersFlag; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				latency, err := runSingBoxTest(j.ob)
				results[indexOf(j, entries)] = testResult{entry: j, latency: latency, err: err}
			}
		}()
	}
	for _, e := range entries {
		jobs <- e
	}
	close(jobs)
	wg.Wait()

	// healthy list, sorted by latency
	var working []testResult
	for _, r := range results {
		if r.err == nil {
			working = append(working, r)
		}
	}
	sort.SliceStable(working, func(i, j int) bool { return working[i].latency < working[j].latency })

	var buf bytes.Buffer
	fmt.Fprintf(&buf, "# Working V2ray/sing-box configs\n")
	fmt.Fprintf(&buf, "# source: %s\n", *srcFlag)
	fmt.Fprintf(&buf, "# tested: %s\n", time.Now().Format("2006-01-02 15:04:05 -0700"))
	fmt.Fprintf(&buf, "# total: %d | working: %d | failed: %d\n", len(entries), len(working), len(entries)-len(working))
	for _, r := range working {
		fmt.Fprintf(&buf, "%s\n", r.link)
	}
	if err := os.WriteFile(*outFlag, buf.Bytes(), 0o644); err != nil {
		fatal("write %s: %v", *outFlag, err)
	}
	fmt.Printf("tested: %d working / %d total -> %s\n", len(working), len(entries), *outFlag)

	// reconcile the panel
	reconcile(working)
}

// indexOf locates e in entries (values are unique after dedupe).
func indexOf(e entry, entries []entry) int {
	for i, x := range entries {
		if x.link == e.link {
			return i
		}
	}
	return -1
}

// ---------------- panel API (APIv2, Token header) --------------------------

type api struct {
	base  string
	token string
	c     *http.Client
}

func (a *api) getOutbounds() ([]map[string]interface{}, error) {
	req, _ := http.NewRequest("GET", a.base+"/apiv2/outbounds", nil)
	req.Header.Set("Token", a.token)
	resp, err := a.c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return parseList(resp.Body)
}

func (a *api) save(action string, data interface{}) error {
	payload := url.Values{}
	payload.Set("object", "outbounds")
	payload.Set("action", action)
	b, _ := json.Marshal(data)
	payload.Set("data", string(b))
	req, _ := http.NewRequest("POST", a.base+"/apiv2/save", strings.NewReader(payload.Encode()))
	req.Header.Set("Token", a.token)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := a.c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var d struct {
		Success bool   `json:"success"`
		Msg     string `json:"msg"`
	}
	if err := json.Unmarshal(body, &d); err != nil {
		return fmt.Errorf("bad response: %s", tail(string(body)))
	}
	if !d.Success {
		return fmt.Errorf("server: %s", d.Msg)
	}
	return nil
}

func parseList(r io.Reader) ([]map[string]interface{}, error) {
	var d struct {
		Success bool `json:"success"`
		Obj     struct {
			Outbounds []map[string]interface{} `json:"outbounds"`
		} `json:"obj"`
	}
	if err := json.NewDecoder(r).Decode(&d); err != nil {
		return nil, err
	}
	if !d.Success {
		return nil, fmt.Errorf("server refused list")
	}
	return d.Obj.Outbounds, nil
}

func reconcile(working []testResult) {
	a := &api{base: *panelFlag, token: *tokenFlag, c: &http.Client{Timeout: 60 * time.Second}}

	current, err := a.getOutbounds()
	if err != nil {
		fatal("list outbounds: %v", err)
	}
	currentTags := map[string]bool{}
	for _, ob := range current {
		if t, _ := ob["tag"].(string); t != "" {
			currentTags[t] = true
		}
	}

	// build wanted tags; keep same numbering as the Python script for consistency
	want := []struct {
		tag string
		ob  map[string]interface{}
	}{}
	seen := map[string]bool{}
	// reuse overall ordering: working is already sorted by latency
	for i, r := range working {
		ob := map[string]interface{}{}
		for k, v := range r.ob {
			ob[k] = v
		}
		tag := fmt.Sprintf("%s%03d", *prefixFlag, i)
		clean := cleanRemark(r.remark)
		if clean != "" {
			tag += "-" + clean
		}
		// guarantee uniqueness
		if seen[tag] {
			tag += fmt.Sprintf("-%d", i)
		}
		seen[tag] = true
		ob["tag"] = tag
		want = append(want, struct {
			tag string
			ob  map[string]interface{}
		}{tag, ob})
	}

	var toDelete, toCreate []string
	for t := range currentTags {
		if strings.HasPrefix(t, *prefixFlag) && !seen[t] {
			toDelete = append(toDelete, t)
		}
	}
	sort.Strings(toDelete)
	for _, w := range want {
		if !currentTags[w.tag] {
			toCreate = append(toCreate, w.tag)
		}
	}

	fmt.Printf("reconcile: %d to create, %d to delete\n", len(toCreate), len(toDelete))
	if *dryRunFlag {
		for _, t := range toDelete {
			fmt.Println("[dry-run] would delete", t)
		}
		for _, t := range toCreate {
			fmt.Println("[dry-run] would create", t)
		}
		return
	}

	for _, t := range toDelete {
		if err := a.save("del", t); err != nil {
			fmt.Printf("WARN: could not delete %s: %v (referenced by a rule?)\n", t, err)
		} else {
			fmt.Println("deleted", t)
		}
	}
	byTag := map[string]map[string]interface{}{}
	for _, w := range want {
		byTag[w.tag] = w.ob
	}
	for _, t := range toCreate {
		if err := a.save("new", byTag[t]); err != nil {
			fmt.Printf("WARN: could not create %s: %v\n", t, err)
		} else {
			fmt.Println("created", t)
		}
	}

	if *urltestFlag {
		groupTag := *prefixFlag + "urltest"
		members := []string{}
		for _, w := range want {
			members = append(members, w.tag)
		}
		group := map[string]interface{}{
			"type": "urltest", "tag": groupTag, "outbounds": members,
			"url": "http://www.gstatic.com/generate_204",
			"interval": "5m", "tolerance": 50,
		}
		if currentTags[groupTag] {
			if err := a.save("edit", group); err != nil {
				fmt.Printf("WARN: urltest group edit: %v\n", err)
			} else {
				fmt.Printf("updated %s (%d members)\n", groupTag, len(members))
			}
		} else if len(members) > 0 {
			if err := a.save("new", group); err != nil {
				fmt.Printf("WARN: urltest group create: %v\n", err)
			} else {
				fmt.Printf("created %s (%d members)\n", groupTag, len(members))
			}
		}
	}
}

func cleanRemark(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			b.WriteRune(r)
		}
		if b.Len() >= 20 {
			break
		}
	}
	s = strings.Trim(b.String(), ".-")
	return s
}

// ---------------- source + testing helpers ----------------------------------

func loadSource(src string) ([]byte, error) {
	if strings.HasPrefix(src, "http://") || strings.HasPrefix(src, "https://") {
		client := &http.Client{Timeout: 30 * time.Second}
		resp, err := client.Get(src)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("http %d", resp.StatusCode)
		}
		return io.ReadAll(resp.Body)
	}
	return os.ReadFile(src)
}

func parseLinks(raw []byte) []string {
	var out []string
	seen := map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		c, ok := normalize(line)
		if !ok || seen[c] {
			continue
		}
		seen[c] = true
		out = append(out, c)
	}
	return out
}

func normalize(line string) (string, bool) {
	if strings.Contains(line, "://") {
		return line, true
	}
	b, err := b64decode(line)
	if err != nil {
		return "", false
	}
	s := string(b)
	if strings.Contains(s, "://") {
		return strings.TrimSpace(s), true
	}
	return "", false
}

func b64decode(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	s = strings.NewReplacer("\n", "", "\r", "", " ", "").Replace(s)
	if m := len(s) % 4; m != 0 {
		s += strings.Repeat("=", 4-m)
	}
	if b, err := base64.StdEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	if b, err := base64.URLEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.RawStdEncoding.DecodeString(s)
}

// runSingBoxTest starts a sing-box instance with a local mixed inbound and
// fetches a generate_204 URL through it; returns latency in ms.
func runSingBoxTest(out map[string]interface{}) (int, error) {
	ob := map[string]interface{}{}
	for k, v := range out {
		ob[k] = v
	}
	ob["tag"] = "proxy"
	port, err := freePort()
	if err != nil {
		return 0, err
	}
	cfg := map[string]interface{}{
		"log":      map[string]interface{}{"level": "error", "timestamp": true},
		"inbounds": []interface{}{map[string]interface{}{"type": "mixed", "tag": "in", "listen": "127.0.0.1", "listen_port": port}},
		"outbounds": []interface{}{ob, map[string]interface{}{"type": "direct", "tag": "direct"}},
		"route":    map[string]interface{}{"final": "proxy"},
	}
	jb, _ := json.MarshalIndent(cfg, "", "  ")
	dir, err := os.MkdirTemp("", "sbtest")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(dir)
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfgPath, jb, 0o600); err != nil {
		return 0, err
	}
	cmd := exec.Command(*sbinFlag, "run", "-c", cfgPath)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	killed := false
	kill := func() {
		if !killed {
			killed = true
			cmd.Process.Kill()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
			}
		}
	}
	defer kill()

	deadline := time.Now().Add(6 * time.Second)
	started := false
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			killed = true
			return 0, fmt.Errorf("sing-box exited early: %v | %s", err, tail(stderr.String()))
		default:
		}
		c, derr := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 400*time.Millisecond)
		if derr == nil {
			c.Close()
			started = true
			break
		}
		time.Sleep(120 * time.Millisecond)
	}
	if !started {
		return 0, fmt.Errorf("sing-box inbound never opened | %s", tail(stderr.String()))
	}

	proxyURL, _ := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", port))
	client := &http.Client{
		Timeout:   *timeoutFlag,
		Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)},
	}
	var lastErr error
	for _, u := range strings.Split(*testURLsFlag, ",") {
		u = strings.TrimSpace(u)
		if u == "" {
			continue
		}
		t0 := time.Now()
		resp, err := client.Get(u)
		if err != nil {
			lastErr = err
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 400 {
			return int(time.Since(t0).Milliseconds()), nil
		}
		lastErr = fmt.Errorf("status %d from %s", resp.StatusCode, u)
	}
	return 0, lastErr
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port, nil
}

func tail(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 300 {
		s = s[len(s)-300:]
	}
	return s
}

func fatal(format string, a ...interface{}) {
	fmt.Fprintf(os.Stderr, "freeconf: "+format+"\n", a...)
	os.Exit(1)
}