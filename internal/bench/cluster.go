package bench

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type ClusterOpts struct {
	Shards      int
	Replicas    int
	Mode        string
	Seats       int
	CommitDelay time.Duration
	HoldTTL     time.Duration
	Admission   bool
	MaxInflight int
	MaxQueue    int
	MaxWait     time.Duration
	Failover    bool
}

type Cluster struct {
	Opts       ClusterOpts
	Bin        string
	LogDir     string
	Groups     [][]string
	procs      map[string]*exec.Cmd
	GatewayURL string
}

func shardPort(s, r int) int { return 7200 + s*10 + r }

func StartCluster(bin, logDir string, o ClusterOpts) (*Cluster, error) {
	_ = os.MkdirAll(logDir, 0o755)
	c := &Cluster{Opts: o, Bin: bin, LogDir: logDir, procs: map[string]*exec.Cmd{}, GatewayURL: "http://127.0.0.1:7100"}
	for s := 0; s < o.Shards; s++ {
		var urls []string
		for r := 0; r < o.Replicas; r++ {
			urls = append(urls, fmt.Sprintf("http://127.0.0.1:%d", shardPort(s, r)))
		}
		c.Groups = append(c.Groups, urls)
	}
	for s := 0; s < o.Shards; s++ {
		for r := 0; r < o.Replicas; r++ {
			var peers []string
			for r2 := 0; r2 < o.Replicas; r2++ {
				if r2 != r {
					peers = append(peers, c.Groups[s][r2])
				}
			}
			id := fmt.Sprintf("s%dr%d", s, r)
			args := []string{"shard", "-id", id, "-shard", fmt.Sprint(s),
				"-addr", fmt.Sprintf("127.0.0.1:%d", shardPort(s, r)),
				"-peers", strings.Join(peers, ","), "-mode", o.Mode,
				"-seats", fmt.Sprint(o.Seats), "-commit", o.CommitDelay.String(), "-ttl", o.HoldTTL.String()}
			if r == 0 {
				args = append(args, "-leader")
			}
			if err := c.spawn(id, args); err != nil {
				return nil, err
			}
		}
	}
	for _, g := range c.Groups {
		for _, u := range g {
			if err := waitHealthy(u); err != nil {
				c.Stop()
				return nil, err
			}
		}
	}
	var gs []string
	for _, g := range c.Groups {
		gs = append(gs, strings.Join(g, ","))
	}
	gargs := []string{"gateway", "-addr", "127.0.0.1:7100", "-groups", strings.Join(gs, ";"), "-mode", o.Mode,
		fmt.Sprintf("-admission=%v", o.Admission), "-max-inflight", fmt.Sprint(o.MaxInflight),
		"-max-queue", fmt.Sprint(o.MaxQueue), "-max-wait", o.MaxWait.String(), fmt.Sprintf("-failover=%v", o.Failover)}
	if err := c.spawn("gateway", gargs); err != nil {
		return nil, err
	}
	if err := waitHealthy(c.GatewayURL); err != nil {
		c.Stop()
		return nil, err
	}
	return c, nil
}

func (c *Cluster) spawn(id string, args []string) error {
	f, err := os.Create(filepath.Join(c.LogDir, id+".log"))
	if err != nil {
		return err
	}
	cmd := exec.Command(c.Bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		return err
	}
	c.procs[id] = cmd
	return nil
}

func waitHealthy(u string) error {
	for i := 0; i < 100; i++ {
		resp, err := http.Get(u + "/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("%s never became healthy", u)
}

// Kill sends SIGKILL to one replica (crash-stop failure).
func (c *Cluster) Kill(shard, replica int) {
	id := fmt.Sprintf("s%dr%d", shard, replica)
	if p := c.procs[id]; p != nil {
		_ = p.Process.Signal(syscall.SIGKILL)
		_, _ = p.Process.Wait()
		delete(c.procs, id)
	}
}

func (c *Cluster) Stop() {
	for id, p := range c.procs {
		_ = p.Process.Signal(syscall.SIGKILL)
		_, _ = p.Process.Wait()
		delete(c.procs, id)
	}
	time.Sleep(300 * time.Millisecond) // let ports free up
}
