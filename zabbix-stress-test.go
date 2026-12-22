// zabbix-stress-test load-tests a Zabbix trapper without zabbix_sender.
//
// Host count defaults to ceil(nvps/items); override it with -hosts N.
// Provision:    -provision -api http://zbx/api_jsonrpc.php (prompts for credentials)
// Fixed load:   -nvps 50000 -duration 60s
// Ramp:         -ramp -nvps 10000 -step 10000 -step-time 20s
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/term"

	"github.com/JvstTeo/zabbix-stress-test/internal/runner"
	"github.com/JvstTeo/zabbix-stress-test/internal/sender"
	"github.com/JvstTeo/zabbix-stress-test/internal/zbxapi"
)

func main() {
	var (
		server    = flag.String("server", "127.0.0.1:10051", "Zabbix server/proxy trapper address")
		hosts     = flag.Int("hosts", 0, "number of stress-testNN hosts; 0 = auto: ceil(nvps/items), each series updated once per second")
		items     = flag.Int("items", 2048, "number of trapper items per host")
		nvps      = flag.Int("nvps", 40960, "target NVPS (initial value with -ramp)")
		duration  = flag.Duration("duration", 60*time.Second, "test duration (ignored with -ramp)")
		batch     = flag.Int("batch", 1000, "values per packet")
		workers   = flag.Int("workers", 32, "concurrent connections")
		timeout   = flag.Duration("timeout", 10*time.Second, "timeout per packet")
		compress  = flag.Bool("compress", false, "compress packets with zlib")
		ramp      = flag.Bool("ramp", false, "increase NVPS in steps until Zabbix stops accepting the load")
		step      = flag.Int("step", 10000, "NVPS increment with -ramp")
		stepTime  = flag.Duration("step-time", 20*time.Second, "step duration with -ramp")
		maxNVPS   = flag.Int("max-nvps", 2_000_000, "NVPS limit with -ramp")
		tolerance = flag.Float64("tolerance", 0.97, "step passes when accepted >= tolerance*target and no errors occur")
		provision = flag.Bool("provision", false, "create hosts and items through the API, then exit")
		verify    = flag.Bool("verify", true, "verify values through the API after the test (requires -api/-user/-password)")
		apiRate   = flag.Float64("api-rate", 5, "maximum API requests per second (0 = unlimited); 429/503 responses reduce the rate automatically")
		apiBatch  = flag.Int("api-batch", 200, "items per item.create request")
		apiURL    = flag.String("api", "", "Zabbix API URL, e.g. http://127.0.0.1:8080/api_jsonrpc.php")
		apiUser   = flag.String("user", "", "API user (or $ZBX_USER; prompts if unset)")
		apiPass   = flag.String("password", "", "API password (prefer $ZBX_PASSWORD or a hidden prompt)")
	)
	flag.Parse()

	switch {
	case *hosts < 0:
		log.Fatal("-hosts must be >= 0")
	case *items <= 0:
		log.Fatal("-items must be > 0")
	case *nvps <= 0:
		log.Fatal("-nvps must be > 0")
	case *batch <= 0:
		log.Fatal("-batch must be > 0")
	case *workers <= 0:
		log.Fatal("-workers must be > 0")
	case *timeout <= 0:
		log.Fatal("-timeout must be > 0")
	case math.IsNaN(*tolerance) || math.IsInf(*tolerance, 0) || *tolerance <= 0 || *tolerance > 1:
		log.Fatal("-tolerance must be in (0, 1]")
	case math.IsNaN(*apiRate) || math.IsInf(*apiRate, 0) || *apiRate < 0:
		log.Fatal("-api-rate must be a finite value >= 0")
	case *apiBatch <= 0:
		log.Fatal("-api-batch must be > 0")
	}
	if *ramp {
		switch {
		case *step <= 0:
			log.Fatal("-step must be > 0 with -ramp")
		case *stepTime <= 0:
			log.Fatal("-step-time must be > 0 with -ramp")
		case *maxNVPS < *nvps:
			log.Fatal("-max-nvps must be >= -nvps")
		}
	} else if *duration <= 0 {
		log.Fatal("-duration must be > 0")
	}

	hostsFor := func(n int) int {
		if *hosts > 0 {
			return *hosts
		}
		return (n + *items - 1) / *items
	}
	maxHosts := hostsFor(*nvps)
	if *ramp {
		maxHosts = hostsFor(*maxNVPS)
		if *provision {
			log.Printf("-ramp -provision: host count is based on -max-nvps=%d (%d hosts); set -max-nvps or -hosts", *maxNVPS, maxHosts)
		}
	}
	hostNames := make([]string, maxHosts)
	for i := range hostNames {
		hostNames[i] = fmt.Sprintf("stress-test%02d", i+1)
	}
	keys := make([]string, *items)
	for i := range keys {
		keys[i] = fmt.Sprintf("stress.test.item%d", i)
	}

	var api *zbxapi.Client
	if *apiURL != "" {
		user, pass := credentials(*apiUser, *apiPass)
		api = zbxapi.New(*apiURL)
		if *apiRate > 0 {
			api.MinInterval = time.Duration(float64(time.Second) / *apiRate)
		}
		api.BatchSize = *apiBatch
		api.Log = log.Printf
		if err := api.Login(user, pass); err != nil {
			log.Fatalf("API login: %v", err)
		}
	}
	if *provision {
		if api == nil {
			log.Fatal("-provision requires -api")
		}
		if err := api.Provision("stress-test", hostNames, keys, log.Printf); err != nil {
			log.Fatalf("provision: %v", err)
		}
		return
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := runner.New(runner.Config{
		Client:     &sender.Client{Addr: *server, Timeout: *timeout, Compress: *compress},
		HostNames:  hostNames,
		Keys:       keys,
		Batch:      *batch,
		Workers:    *workers,
		QueueDepth: *workers * 2,
	})
	fmt.Printf("server=%s items/host=%d batch=%d workers=%d compress=%v hosts=%s\n",
		*server, *items, *batch, *workers, *compress, map[bool]string{true: "auto", false: fmt.Sprint(*hosts)}[*hosts == 0])

	live := func(sec int, ok, failed, errs int64) {
		fmt.Printf("  %3ds  accepted=%-8d failed=%-6d pkt_errors=%d\n", sec, ok, failed, errs)
	}
	began := time.Now()

	if !*ramp {
		p := r.Run(ctx, *nvps, hostsFor(*nvps), *duration, live)
		report([]runner.Phase{p}, *tolerance)
		verifyValues(api, *verify, hostNames[0], keys, began)
		return
	}

	var phases []runner.Phase
	for t := *nvps; t <= *maxNVPS && ctx.Err() == nil; t += *step {
		fmt.Printf("\n▶ step %d NVPS, hosts %d\n", t, hostsFor(t))
		p := r.Run(ctx, t, hostsFor(t), *stepTime, live)
		phases = append(phases, p)
		fmt.Println("  →", p)
		if !passed(p, *tolerance) {
			fmt.Println("  ✗ ceiling found")
			break
		}
	}
	report(phases, *tolerance)
	verifyValues(api, *verify, hostNames[0], keys, began)
}

// credentials resolves the username and password from flags, the environment, or a terminal prompt.
func credentials(user, pass string) (string, string) {
	if user == "" {
		user = os.Getenv("ZBX_USER")
	}
	if pass == "" {
		pass = os.Getenv("ZBX_PASSWORD")
	}
	if user != "" && pass != "" {
		return user, pass
	}
	if !term.IsTerminal(int(os.Stdin.Fd())) {
		log.Fatal("API credentials missing: set ZBX_USER and ZBX_PASSWORD (stdin is not a terminal)")
	}
	if user == "" {
		fmt.Fprint(os.Stderr, "Zabbix API user: ")
		fmt.Scanln(&user)
	}
	if pass == "" {
		fmt.Fprintf(os.Stderr, "Password for %s: ", user)
		b, err := term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Fprintln(os.Stderr)
		if err != nil {
			log.Fatalf("read password: %v", err)
		}
		pass = string(b)
	}
	return user, pass
}

func passed(p runner.Phase, tol float64) bool {
	return p.Accepted() >= tol*float64(p.Target) && p.Failed == 0 && p.Errors == 0 && p.Dropped == 0
}

func report(ps []runner.Phase, tol float64) {
	fmt.Println("\n══════════ SUMMARY ══════════")
	fmt.Printf("%-9s %-10s %-9s %-7s %-7s %-8s %-9s %-9s %s\n", "target", "accepted", "failed", "errors", "dropped", "lag", "p50", "p99", "")
	best := 0.0
	for _, p := range ps {
		mark := "ok"
		if !passed(p, tol) {
			mark = "FAIL"
		} else if p.Accepted() > best {
			best = p.Accepted()
		}
		fmt.Printf("%-9d %-10.0f %-9d %-7d %-7d %-8v %-9v %-9v %s\n", p.Target, p.Accepted(), p.Failed, p.Errors, p.Dropped,
			p.MaxLag.Round(time.Millisecond), p.P50.Round(time.Millisecond), p.P99.Round(time.Millisecond), mark)
		if p.FirstErr != "" {
			fmt.Printf("          first error: %s\n", p.FirstErr)
		}
		if p.Failed > 0 {
			fmt.Println("          failed>0: the server rejected values, probably because a host/item is missing (run -provision)")
		}
	}
	if len(ps) > 1 || best > 0 {
		fmt.Printf("\nMaximum sustainable NVPS: %.0f\n", best)
	}
}

func verifyValues(api *zbxapi.Client, enabled bool, host string, keys []string, since time.Time) {
	if api == nil || !enabled {
		return
	}
	time.Sleep(3 * time.Second) // Allow the history syncer to flush its cache.
	n := len(keys)
	if n > 200 {
		n = 200
	}
	have, err := api.Sample(host, keys[:n], since.Unix())
	if err != nil {
		fmt.Println("verify:", err)
		return
	}
	fmt.Printf("API verification: %d of %d items on host %s received a value after the test started\n", have, n, host)
}
