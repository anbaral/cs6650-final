// skyreroute: one binary, three roles.
//
//	skyreroute shard   -id s0r0 -shard 0 -addr :7200 -peers http://...,http://... -leader
//	skyreroute gateway -addr :7100 -groups "u1,u2,u3;u4,u5,u6" -admission -failover
//	skyreroute bench   scaling|surge|contention|failover|rejoin|fairness|worstcase|all [-quick] [-shard-hosts ip,ip,... -gateway-host ip]
//	skyreroute agent   -addr 0.0.0.0:7000   (process control for multi-machine runs)
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"skyreroute/internal/bench"
	"skyreroute/internal/gateway"
	"skyreroute/internal/shard"
)

func split(s, sep string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, sep)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: skyreroute shard|gateway|bench ...")
		os.Exit(2)
	}
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	switch os.Args[1] {
	case "shard":
		fs := flag.NewFlagSet("shard", flag.ExitOnError)
		id := fs.String("id", "s0r0", "replica id")
		sid := fs.Int("shard", 0, "shard number")
		addr := fs.String("addr", "127.0.0.1:7200", "listen address")
		peers := fs.String("peers", "", "comma-separated peer base URLs")
		leader := fs.Bool("leader", false, "start as leader")
		mode := fs.String("mode", "safe", "safe|naive")
		seats := fs.Int("seats", 180, "seats per flight")
		commit := fs.Duration("commit", 5*time.Millisecond, "simulated durable-write latency")
		ttl := fs.Duration("ttl", 30*time.Second, "seat hold TTL")
		fs.Parse(os.Args[2:])
		n := shard.New(shard.Config{ID: *id, ShardID: *sid, Addr: *addr, Peers: split(*peers, ","), Leader: *leader,
			Mode: *mode, Seats: *seats, CommitDelay: *commit, HoldTTL: *ttl})
		log.Fatal(n.Run())
	case "gateway":
		fs := flag.NewFlagSet("gateway", flag.ExitOnError)
		addr := fs.String("addr", "127.0.0.1:7100", "listen address")
		groups := fs.String("groups", "", "shard groups: replicas comma-separated, groups semicolon-separated")
		mode := fs.String("mode", "safe", "safe|naive")
		adm := fs.Bool("admission", false, "enable waiting room")
		mi := fs.Int("max-inflight", 4, "per-shard in-flight limit")
		mq := fs.Int("max-queue", 100, "per-shard waiting-room size")
		mw := fs.Duration("max-wait", 750*time.Millisecond, "max time in waiting room")
		fo := fs.Bool("failover", false, "enable leader failure detection + promotion")
		hb := fs.Int("heartbeat-ms", 100, "heartbeat interval")
		ml := fs.Int("miss-limit", 3, "missed heartbeats before failover")
		fs.Parse(os.Args[2:])
		var gs [][]string
		for _, g := range split(*groups, ";") {
			gs = append(gs, split(g, ","))
		}
		gw := gateway.New(gateway.Config{Addr: *addr, Groups: gs, Mode: *mode, Admission: *adm, MaxInflight: *mi,
			MaxQueue: *mq, MaxWait: *mw, Failover: *fo, HeartbeatMs: *hb, MissLimit: *ml})
		log.Fatal(gw.Run())
	case "agent":
		fs := flag.NewFlagSet("agent", flag.ExitOnError)
		addr := fs.String("addr", "0.0.0.0:7000", "listen address")
		fs.Parse(os.Args[2:])
		self, _ := os.Executable()
		log.Fatal(bench.RunAgent(*addr, self))
	case "bench":
		fs := flag.NewFlagSet("bench", flag.ExitOnError)
		quick := fs.Bool("quick", false, "short runs for smoke testing")
		results := fs.String("results", "results", "output directory")
		shardHosts := fs.String("shard-hosts", "", "run replicas on these agent hosts (comma-separated; a multiple of 3, host i in zone i%3)")
		gwHost := fs.String("gateway-host", "", "agent host for the gateway (with -shard-hosts)")
		if len(os.Args) < 3 {
			log.Fatal("bench needs an experiment name")
		}
		exp := os.Args[2]
		fs.Parse(os.Args[3:])
		if *shardHosts != "" {
			bench.Hosts = &bench.HostPlan{ShardHosts: split(*shardHosts, ","), GatewayHost: *gwHost}
		}
		self, _ := os.Executable()
		self, _ = filepath.Abs(self)
		env := bench.Env{Bin: self, Results: *results, Quick: *quick}
		run := map[string]func(){"scaling": env.Scaling, "surge": env.Surge, "contention": env.Contention,
			"failover": env.Failover, "rejoin": env.Rejoin, "fairness": env.Fairness, "worstcase": env.WorstCase}
		if exp == "all" {
			for _, k := range []string{"scaling", "surge", "contention", "failover", "rejoin", "fairness", "worstcase"} {
				run[k]()
			}
			return
		}
		f, ok := run[exp]
		if !ok {
			log.Fatalf("unknown experiment %q", exp)
		}
		f()
	default:
		log.Fatalf("unknown command %q", os.Args[1])
	}
}
