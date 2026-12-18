package main

// mqbench: MQTT QoS benchmark for the revised experiments.
//
//   mqbench run    -config run.json      one measurement run (see Config)
//   mqbench record -broker H:P -filter 'v1/#' -seconds 600 -out trace.csv
//   mqbench version
//
// Publishers and subscribers run in the same process on one host, so every
// latency is the difference of two readings of the same clock. Every payload
// starts with a 17-byte header: magic 0xB7, publisher index (uint32),
// sequence number (uint32), application send timestamp (int64 Unix ns).

import (
	"bufio"
	"compress/gzip"
	"crypto/rand"
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const version = "mqbench 1.0.2"
const hdrLen = 17
const magic = 0xB7
const wStride = 100000 // publisher index = workload*wStride + i

type Workload struct {
	Name string `json:"name"`
	Type string `json:"type"` // paced | burst | replay
	// paced
	Publishers int     `json:"publishers"`
	Rate       float64 `json:"rate"`       // aggregate msg/s
	WarmupS    float64 `json:"warmup_s"`   // excluded from latency statistics
	DurationS  float64 `json:"duration_s"` // measured period after warm-up
	Total      int     `json:"total"`      // if >0: stop after Total messages in all
	// burst
	PerPublisher int     `json:"per_publisher"` // messages per publisher per burst
	IntervalS    float64 `json:"interval_s"`    // spacing of a publisher's messages within a burst (0 = back to back)
	Bursts       int     `json:"bursts"`
	GapS         float64 `json:"gap_s"`
	// replay
	Trace string  `json:"trace"`
	Speed float64 `json:"speed"`
	// common
	StartS  float64 `json:"start_s"` // offset from the common release instant
	Payload int     `json:"payload"`
	QoS     *int    `json:"qos"` // absent: run QoS; replay: -2 = recorded QoS
}

type Config struct {
	Broker         string     `json:"broker"`
	BindIP         string     `json:"bind_ip"`
	RunID          string     `json:"run_id"`
	OutDir         string     `json:"out_dir"`
	QoS            int        `json:"qos"`
	Payload        int        `json:"payload"`
	ClientInflight int        `json:"client_inflight"`
	CleanSession   bool       `json:"clean_session"`
	Reconnect      bool       `json:"reconnect"`
	ConnectRate    float64    `json:"connect_rate"`
	Subscribers    int        `json:"subscribers"`
	SharedGroup    string     `json:"shared_group"`
	DrainS         float64    `json:"drain_s"`
	EarlyExit      bool       `json:"early_exit"` // end drain once everything is received
	LateS          float64    `json:"late_s"`     // threshold for "late" deliveries
	RawLogs        bool       `json:"raw_logs"`
	Workloads      []Workload `json:"workloads"`
}

func uuid4() string {
	b := make([]byte, 16)
	rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func die(f string, a ...any) { fmt.Fprintf(os.Stderr, "mqbench: "+f+"\n", a...); os.Exit(1) }

// ---------------- events ----------------

type evLog struct {
	mu sync.Mutex
	w  *bufio.Writer
	f  *os.File
}

func newEvLog(path string) *evLog {
	f, err := os.Create(path)
	if err != nil {
		die("%v", err)
	}
	e := &evLog{f: f, w: bufio.NewWriter(f)}
	e.w.WriteString("t_ns,client,event\n")
	return e
}

func (e *evLog) add(client, ev string, ns int64) {
	e.mu.Lock()
	fmt.Fprintf(e.w, "%d,%s,%s\n", ns, client, ev)
	e.mu.Unlock()
}

func (e *evLog) close() { e.mu.Lock(); e.w.Flush(); e.f.Close(); e.mu.Unlock() }

// ---------------- trace ----------------

type traceRec struct {
	t     float64
	topic string
	qos   byte
	size  int
}

func loadTrace(path string) []traceRec {
	f, err := os.Open(path)
	if err != nil {
		die("trace: %v", err)
	}
	defer f.Close()
	r := csv.NewReader(f)
	rows, err := r.ReadAll()
	if err != nil {
		die("trace: %v", err)
	}
	var out []traceRec
	var t0 float64
	for i, row := range rows {
		if i == 0 && row[0] == "t_ns" {
			continue
		}
		ns, _ := strconv.ParseFloat(row[0], 64)
		q, _ := strconv.Atoi(row[2])
		sz, _ := strconv.Atoi(row[4])
		if len(out) == 0 {
			t0 = ns
		}
		out = append(out, traceRec{t: (ns - t0) / 1e9, topic: row[1], qos: byte(q), size: sz})
	}
	return out
}

// ---------------- publishers ----------------

type pubState struct {
	idx    uint32
	wl     int
	client *Client
	id     string
	mu     sync.Mutex
	msgs   []*OutMsg
	sched  []int64
}

func makePayload(size int, idx, seq uint32, ts int64) []byte {
	if size < hdrLen {
		size = hdrLen
	}
	p := make([]byte, size)
	p[0] = magic
	binary.BigEndian.PutUint32(p[1:], idx)
	binary.BigEndian.PutUint32(p[5:], seq)
	binary.BigEndian.PutUint64(p[9:], uint64(ts))
	return p
}

func (p *pubState) publish(topic string, qos byte, size int, sched int64) {
	p.mu.Lock()
	seq := uint32(len(p.msgs))
	call := now()
	ts := sched
	if ts == 0 {
		ts = call
	}
	m := &OutMsg{Topic: topic, QoS: qos, Payload: makePayload(size, p.idx, seq, ts), CallNs: call}
	p.msgs = append(p.msgs, m)
	p.sched = append(p.sched, ts)
	p.mu.Unlock()
	p.client.Publish(m)
}

func sleepUntil(t int64) {
	d := time.Duration(t - now())
	if d > 0 {
		time.Sleep(d)
	}
}

// ---------------- subscriber accounting ----------------

type recvRec struct {
	sub    uint16
	pub    uint32
	seq    uint32
	sendNs int64
	recvNs int64
	qos    byte
	dup    bool
}

type wlAcc struct {
	lat     []int64 // ns, unique deliveries inside the measurement window
	lastRcv int64
	jitSum  float64
	jitN    int64
	lastLat int64
	hasLast bool
	recvBy  map[int]int64 // per-second (by receive time) counts
	sendBin map[int][3]float64
}

type subAcc struct {
	seen     map[uint32][]uint64
	unique   int64
	dups     int64
	mqttDup  int64
	late     int64
	foreign  int64
	firstNs  int64
	lastNs   int64
	byWl     map[int]*wlAcc
	uniqueWl map[int]int64
}

func (s *subAcc) mark(pub, seq uint32) bool {
	b := s.seen[pub]
	w := int(seq / 64)
	if w >= len(b) {
		nb := make([]uint64, w+1+len(b))
		copy(nb, b)
		b = nb
		s.seen[pub] = b
	}
	bit := uint64(1) << (seq % 64)
	if b[w]&bit != 0 {
		return false
	}
	b[w] |= bit
	return true
}

// ---------------- run ----------------

type wlRuntime struct {
	w          Workload
	qos        byte
	topic      string
	startNs    int64
	measFromNs int64
	measToNs   int64
	endNs      atomic.Int64
	pubs       []*pubState
	releaseLog []int64
}

func pctl(sorted []int64, p float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	if len(sorted) == 1 {
		return float64(sorted[0])
	}
	h := p / 100 * float64(len(sorted)-1)
	lo := int(math.Floor(h))
	hi := int(math.Ceil(h))
	return float64(sorted[lo]) + (h-float64(lo))*float64(sorted[hi]-sorted[lo])
}

func procCPU() (float64, [2]uint64) {
	// own CPU seconds and host (busy, total) jiffies
	var self float64
	if b, err := os.ReadFile("/proc/self/stat"); err == nil {
		s := string(b)
		f := strings.Fields(s[strings.LastIndex(s, ")")+2:])
		u, _ := strconv.ParseFloat(f[11], 64)
		st, _ := strconv.ParseFloat(f[12], 64)
		self = (u + st) / 100
	}
	var host [2]uint64
	if b, err := os.ReadFile("/proc/stat"); err == nil {
		line := strings.SplitN(string(b), "\n", 2)[0]
		f := strings.Fields(line)[1:]
		var tot, idle uint64
		for i, x := range f {
			v, _ := strconv.ParseUint(x, 10, 64)
			tot += v
			if i == 3 || i == 4 {
				idle += v
			}
		}
		host = [2]uint64{tot - idle, tot}
	}
	return self, host
}

func run(cfgPath string) {
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		die("%v", err)
	}
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		die("config: %v", err)
	}
	if cfg.ClientInflight == 0 {
		cfg.ClientInflight = 20
	}
	if cfg.ConnectRate == 0 {
		cfg.ConnectRate = 200
	}
	if cfg.Subscribers == 0 {
		cfg.Subscribers = 1
	}
	if cfg.LateS == 0 {
		cfg.LateS = 5
	}
	if cfg.Payload == 0 {
		cfg.Payload = 19
	}
	os.MkdirAll(cfg.OutDir, 0o755)
	os.WriteFile(filepath.Join(cfg.OutDir, "config.json"), raw, 0o644)
	ev := newEvLog(filepath.Join(cfg.OutDir, "events.csv"))
	root := "bench/" + cfg.RunID
	runQoS := byte(cfg.QoS)

	// ---- subscriber side ----
	recvCh := make(chan recvRec, 1<<16)
	var rawW *gzip.Writer
	var rawF *os.File
	if cfg.RawLogs {
		rawF, _ = os.Create(filepath.Join(cfg.OutDir, "recv.csv.gz"))
		rawW = gzip.NewWriter(rawF)
		rawW.Write([]byte("sub,pub,seq,send_ns,recv_ns,qos,mqtt_dup\n"))
	}
	var wls []*wlRuntime
	subs := make([]*subAcc, cfg.Subscribers)
	for i := range subs {
		subs[i] = &subAcc{seen: map[uint32][]uint64{}, byWl: map[int]*wlAcc{}, uniqueWl: map[int]int64{}}
	}
	var lastPublishEnd atomic.Int64
	aggDone := make(chan struct{})
	var aggMu sync.Mutex // held while processing; lets the drain loop read counters
	go func() {
		bw := bufio.NewWriterSize(rawW, 1<<20)
		for r := range recvCh {
			aggMu.Lock()
			s := subs[r.sub]
			if rawW != nil {
				d := 0
				if r.dup {
					d = 1
				}
				fmt.Fprintf(bw, "%d,%d,%d,%d,%d,%d,%d\n", r.sub, r.pub, r.seq, r.sendNs, r.recvNs, r.qos, d)
			}
			if r.dup {
				s.mqttDup++
			}
			if s.firstNs == 0 {
				s.firstNs = r.recvNs
			}
			s.lastNs = r.recvNs
			if !s.mark(r.pub, r.seq) {
				s.dups++
				aggMu.Unlock()
				continue
			}
			s.unique++
			wi := int(r.pub / wStride)
			s.uniqueWl[wi]++
			if le := lastPublishEnd.Load(); le > 0 && r.recvNs-le > int64(cfg.LateS*1e9) {
				s.late++
			}
			if wi < len(wls) {
				w := wls[wi]
				a := s.byWl[wi]
				if a == nil {
					a = &wlAcc{recvBy: map[int]int64{}, sendBin: map[int][3]float64{}}
					s.byWl[wi] = a
				}
				lat := r.recvNs - r.sendNs
				if r.recvNs > a.lastRcv {
					a.lastRcv = r.recvNs
				}
				a.recvBy[int((r.recvNs-w.startNs)/1e9)]++
				sb := int((r.sendNs - w.startNs) / 1e7) // 10-ms bins by send time
				v := a.sendBin[sb]
				v[0]++
				v[1] += float64(lat)
				if float64(lat) > v[2] {
					v[2] = float64(lat)
				}
				a.sendBin[sb] = v
				if r.sendNs >= w.measFromNs && (w.measToNs == 0 || r.sendNs <= w.measToNs) {
					a.lat = append(a.lat, lat)
					if a.hasLast {
						a.jitSum += math.Abs(float64(lat - a.lastLat))
						a.jitN++
					}
					a.lastLat = lat
					a.hasLast = true
				}
			}
			aggMu.Unlock()
		}
		bw.Flush()
		close(aggDone)
	}()

	filter := root + "/#"
	if cfg.SharedGroup != "" {
		filter = "$share/" + cfg.SharedGroup + "/" + filter
	}
	var subClients []*Client
	for k := 0; k < cfg.Subscribers; k++ {
		k := k
		id := fmt.Sprintf("sub-%s-%d", cfg.RunID, k)
		c := NewClient(ClientOpts{Addr: cfg.Broker, BindIP: cfg.BindIP, ClientID: id,
			CleanSession: cfg.CleanSession, Inflight: cfg.ClientInflight, Reconnect: cfg.Reconnect,
			Subs:    []SubSpec{{Filter: filter, QoS: runQoS}},
			OnEvent: func(e string, ns int64) { ev.add(id, e, ns) },
			OnMessage: func(m *Message) {
				p := m.Payload
				if len(p) < hdrLen || p[0] != magic {
					aggMu.Lock()
					subs[k].foreign++
					aggMu.Unlock()
					return
				}
				recvCh <- recvRec{sub: uint16(k), pub: binary.BigEndian.Uint32(p[1:]),
					seq: binary.BigEndian.Uint32(p[5:]), sendNs: int64(binary.BigEndian.Uint64(p[9:])),
					recvNs: m.RecvNs, qos: m.QoS, dup: m.Dup}
			}})
		if err := c.Connect(); err != nil {
			die("subscriber connect: %v", err)
		}
		subClients = append(subClients, c)
	}

	// ---- publishers ----
	connGap := time.Duration(float64(time.Second) / cfg.ConnectRate)
	for wi, w := range cfg.Workloads {
		rt := &wlRuntime{w: w, topic: fmt.Sprintf("%s/w%d", root, wi)}
		q := cfg.QoS
		if w.QoS != nil && *w.QoS >= 0 {
			q = *w.QoS
		}
		rt.qos = byte(q)
		if w.Payload == 0 {
			rt.w.Payload = cfg.Payload
		}
		n := w.Publishers
		var trace []traceRec
		var topicIdx map[string]int
		if w.Type == "replay" {
			trace = loadTrace(w.Trace)
			topicIdx = map[string]int{}
			for _, r := range trace {
				if _, ok := topicIdx[r.topic]; !ok {
					topicIdx[r.topic] = len(topicIdx)
				}
			}
			n = len(topicIdx)
		}
		for i := 0; i < n; i++ {
			id := uuid4()
			ps := &pubState{idx: uint32(wi*wStride + i), wl: wi, id: id}
			ps.client = NewClient(ClientOpts{Addr: cfg.Broker, BindIP: cfg.BindIP, ClientID: id,
				CleanSession: cfg.CleanSession, Inflight: cfg.ClientInflight, Reconnect: cfg.Reconnect,
				OnEvent: func(e string, ns int64) { ev.add(id, e, ns) }})
			var err error
			for try := 0; try < 5; try++ {
				if err = ps.client.Connect(); err == nil {
					break
				}
				time.Sleep(500 * time.Millisecond)
			}
			if err != nil {
				die("publisher %d connect: %v", i, err)
			}
			rt.pubs = append(rt.pubs, ps)
			time.Sleep(connGap)
		}
		wls = append(wls, rt)
		_ = trace
	}

	// ---- release ----
	time.Sleep(500 * time.Millisecond)
	cpu0, host0 := procCPU()
	release := now() + int64(200*time.Millisecond)
	for _, rt := range wls {
		rt.startNs = release + int64(rt.w.StartS*1e9)
		rt.measFromNs = rt.startNs
		if rt.w.Type == "paced" {
			rt.measFromNs = rt.startNs + int64(rt.w.WarmupS*1e9)
			if rt.w.Total == 0 {
				rt.measToNs = rt.measFromNs + int64(rt.w.DurationS*1e9)
			}
		}
	}
	fmt.Printf("EVENT release %d\n", release)
	ev.add("-", "release", release)

	var wg sync.WaitGroup
	for wi, rt := range wls {
		wi, rt := wi, rt
		switch rt.w.Type {
		case "paced":
			n := len(rt.pubs)
			iv := float64(n) / rt.w.Rate * 1e9 // per-publisher interval, ns
			totalPer := -1
			if rt.w.Total > 0 {
				totalPer = rt.w.Total / n
			}
			endAt := rt.startNs + int64((rt.w.WarmupS+rt.w.DurationS)*1e9)
			for i, ps := range rt.pubs {
				i, ps := i, ps
				count := totalPer
				if totalPer >= 0 && i < rt.w.Total%n {
					count++
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					first := float64(rt.startNs) + float64(i)/float64(n)*iv
					for k := 0; ; k++ {
						t := int64(first + float64(k)*iv)
						if count >= 0 && k >= count {
							break
						}
						if count < 0 && t >= endAt {
							break
						}
						sleepUntil(t)
						ps.publish(rt.topic, rt.qos, rt.w.Payload, t)
					}
				}()
			}
		case "burst":
			nb := rt.w.Bursts
			if nb == 0 {
				nb = 1
			}
			per := rt.w.PerPublisher
			if per == 0 {
				per = 10
			}
			for _, ps := range rt.pubs {
				ps := ps
				wg.Add(1)
				go func() {
					defer wg.Done()
					for b := 0; b < nb; b++ {
						t := rt.startNs + int64(float64(b)*rt.w.GapS*1e9)
						for k := 0; k < per; k++ {
							if rt.w.IntervalS > 0 {
								tk := t + int64(float64(k)*rt.w.IntervalS*1e9)
								sleepUntil(tk)
								ps.publish(rt.topic, rt.qos, rt.w.Payload, tk)
							} else {
								if k == 0 {
									sleepUntil(t)
								}
								ps.publish(rt.topic, rt.qos, rt.w.Payload, 0)
							}
						}
					}
				}()
			}
			go func() {
				for b := 0; b < nb; b++ {
					t := rt.startNs + int64(float64(b)*rt.w.GapS*1e9)
					fmt.Printf("EVENT burst %d %d %d\n", wi, b, t)
					ev.add("-", fmt.Sprintf("burst_%d_%d", wi, b), t)
				}
			}()
		case "replay":
			trace := loadTrace(rt.w.Trace)
			topicIdx := map[string]int{}
			for _, r := range trace {
				if _, ok := topicIdx[r.topic]; !ok {
					topicIdx[r.topic] = len(topicIdx)
				}
			}
			speed := rt.w.Speed
			if speed == 0 {
				speed = 1
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, r := range trace {
					t := rt.startNs + int64(r.t/speed*1e9)
					sleepUntil(t)
					q := rt.qos
					if rt.w.QoS != nil && *rt.w.QoS == -2 {
						q = r.qos
					}
					size := r.size
					if rt.w.Payload > 0 && rt.w.Payload != cfg.Payload {
						size = rt.w.Payload
					}
					ps := rt.pubs[topicIdx[r.topic]]
					ps.publish(rt.topic+"/"+r.topic, q, size, t)
				}
			}()
		default:
			die("unknown workload type %q", rt.w.Type)
		}
	}
	wg.Wait()
	pubEnd := now()
	lastPublishEnd.Store(pubEnd)
	ev.add("-", "publish_end", pubEnd)
	fmt.Printf("EVENT publish_end %d\n", pubEnd)

	// ---- drain ----
	var sentTotal int64
	for _, rt := range wls {
		for _, ps := range rt.pubs {
			sentTotal += int64(len(ps.msgs))
		}
	}
	drainEnd := pubEnd + int64(cfg.DrainS*1e9)
	for now() < drainEnd {
		time.Sleep(250 * time.Millisecond)
		if cfg.EarlyExit {
			outstanding := 0
			for _, rt := range wls {
				for _, ps := range rt.pubs {
					outstanding += ps.client.Outstanding()
				}
			}
			aggMu.Lock()
			done := outstanding == 0 && len(recvCh) == 0
			if done {
				for _, s := range subs {
					if cfg.SharedGroup == "" && s.unique < sentTotal {
						done = false
					}
				}
				if cfg.SharedGroup != "" {
					var u int64
					for _, s := range subs {
						u += s.unique
					}
					done = done && u >= sentTotal
				}
			}
			aggMu.Unlock()
			if done {
				time.Sleep(time.Second)
				break
			}
		}
	}
	endNs := now()
	cpu1, host1 := procCPU()
	for _, c := range subClients {
		c.Close()
	}
	for _, rt := range wls {
		for _, ps := range rt.pubs {
			ps.client.Close()
		}
	}
	time.Sleep(100 * time.Millisecond)
	close(recvCh)
	<-aggDone
	if rawW != nil {
		rawW.Close()
		rawF.Close()
	}
	ev.add("-", "end", endNs)
	ev.close()

	writeSummary(cfg, wls, subs, release, pubEnd, endNs, cpu1-cpu0, host0, host1)
}

func writeSummary(cfg Config, wls []*wlRuntime, subs []*subAcc, release, pubEnd, endNs int64,
	genCPU float64, h0, h1 [2]uint64) {
	type latStats map[string]float64
	type wlOut struct {
		Name, Type    string
		QoS           int
		Publishers    int
		Sent          int64
		Written       int64
		Unwritten     int64
		Acked         int64
		Unacked       int64
		Resent        int64
		FirstCallNs   int64
		LastCallNs    int64
		DurationS     float64
		AchievedRate  float64 // publish calls per second in the measurement window
		TargetRate    float64
		UniqueRecv    []int64 // per subscriber (or one entry for shared)
		Lost          []int64
		Latency       []latStats // per subscriber, ns-based stats in ms
		Jitter        []float64
		Throughput    []float64
		DeliverySpanS []float64
		QueueingMs    latStats // write - app timestamp
		AckMs         latStats // ack - write
		Hist          map[int]int64
		SendBins10ms  map[string][3]float64 `json:",omitempty"`
		RecvPerSecond map[string]int64      `json:",omitempty"`
		SentPerSecond map[string]int64      `json:",omitempty"`
	}
	mkStats := func(v []int64) latStats {
		s := latStats{"n": float64(len(v))}
		if len(v) == 0 {
			return s
		}
		sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
		var sum, sq float64
		for _, x := range v {
			f := float64(x) / 1e6
			sum += f
			sq += f * f
		}
		n := float64(len(v))
		mean := sum / n
		sd := 0.0
		if n > 1 {
			sd = math.Sqrt(math.Max(0, (sq-n*mean*mean)/(n-1)))
		}
		s["mean"] = mean
		s["sd"] = sd
		s["min"] = float64(v[0]) / 1e6
		s["max"] = float64(v[len(v)-1]) / 1e6
		for _, p := range []float64{25, 50, 75, 90, 95, 99, 99.9} {
			s[fmt.Sprintf("p%g", p)] = pctl(v, p) / 1e6
		}
		return s
	}
	var outs []wlOut
	for wi, rt := range wls {
		o := wlOut{Name: rt.w.Name, Type: rt.w.Type, QoS: int(rt.qos), Publishers: len(rt.pubs), TargetRate: rt.w.Rate,
			Hist: map[int]int64{}, SentPerSecond: map[string]int64{}}
		var qv, av []int64
		var measCalls int64
		for _, ps := range rt.pubs {
			ps.mu.Lock()
			for i, m := range ps.msgs {
				o.Sent++
				if o.FirstCallNs == 0 || m.CallNs < o.FirstCallNs {
					o.FirstCallNs = m.CallNs
				}
				if m.CallNs > o.LastCallNs {
					o.LastCallNs = m.CallNs
				}
				o.SentPerSecond[strconv.Itoa(int((m.CallNs-rt.startNs)/1e9))]++
				sched := ps.sched[i]
				if sched >= rt.measFromNs && (rt.measToNs == 0 || sched <= rt.measToNs) {
					measCalls++
				}
				if m.WriteNs > 0 {
					o.Written++
					qv = append(qv, m.WriteNs-sched)
				} else {
					o.Unwritten++
				}
				if m.QoS > 0 {
					if m.AckNs > 0 {
						o.Acked++
						if m.WriteNs > 0 {
							av = append(av, m.AckNs-m.WriteNs)
						}
					} else {
						o.Unacked++
					}
				}
				o.Resent += int64(m.Resent)
			}
			ps.mu.Unlock()
		}
		o.DurationS = float64(o.LastCallNs-o.FirstCallNs) / 1e9
		if rt.w.Type == "paced" {
			win := rt.w.DurationS
			if rt.w.Total > 0 || win == 0 {
				win = o.DurationS
			}
			if win > 0 {
				o.AchievedRate = float64(measCalls) / win
			}
		} else if o.DurationS > 0 {
			o.AchievedRate = float64(o.Sent) / o.DurationS
		}
		o.QueueingMs = mkStats(qv)
		o.AckMs = mkStats(av)
		dur := o.DurationS
		if dur < 1e-3 {
			dur = 1e-3
		}
		addSub := func(uniq int64, a *wlAcc) {
			o.UniqueRecv = append(o.UniqueRecv, uniq)
			o.Lost = append(o.Lost, o.Sent-uniq)
			span := dur
			if a != nil && a.lastRcv > o.FirstCallNs {
				span = float64(a.lastRcv-o.FirstCallNs) / 1e9
			}
			o.DeliverySpanS = append(o.DeliverySpanS, span)
			o.Throughput = append(o.Throughput, float64(uniq)/span)
			if a == nil {
				o.Latency = append(o.Latency, latStats{"n": 0})
				o.Jitter = append(o.Jitter, math.NaN())
				return
			}
			for _, l := range a.lat {
				us := float64(l) / 1e3
				if us < 1 {
					us = 1
				}
				o.Hist[int(math.Log(us)/math.Log(1.01))]++
			}
			o.Latency = append(o.Latency, mkStats(a.lat))
			j := math.NaN()
			if a.jitN > 0 {
				j = a.jitSum / float64(a.jitN) / 1e6
			}
			o.Jitter = append(o.Jitter, j)
		}
		if cfg.SharedGroup != "" {
			var u int64
			merged := &wlAcc{}
			for _, s := range subs {
				u += s.uniqueWl[wi]
				if a := s.byWl[wi]; a != nil {
					if a.lastRcv > merged.lastRcv {
						merged.lastRcv = a.lastRcv
					}
					merged.lat = append(merged.lat, a.lat...)
					merged.jitSum += a.jitSum
					merged.jitN += a.jitN
				}
			}
			addSub(u, merged)
		} else {
			for _, s := range subs {
				addSub(s.uniqueWl[wi], s.byWl[wi])
			}
		}
		if a := subs[0].byWl[wi]; a != nil {
			o.SendBins10ms = map[string][3]float64{}
			for k, v := range a.sendBin {
				o.SendBins10ms[strconv.Itoa(k)] = v
			}
			o.RecvPerSecond = map[string]int64{}
			for k, v := range a.recvBy {
				o.RecvPerSecond[strconv.Itoa(k)] = v
			}
		}
		outs = append(outs, o)
	}
	var dups, mqttDup, late, foreign []int64
	for _, s := range subs {
		dups = append(dups, s.dups)
		mqttDup = append(mqttDup, s.mqttDup)
		late = append(late, s.late)
		foreign = append(foreign, s.foreign)
	}
	hostUtil := math.NaN()
	if h1[1] > h0[1] {
		hostUtil = 100 * float64(h1[0]-h0[0]) / float64(h1[1]-h0[1])
	}
	sum := map[string]any{
		"version": version, "run_id": cfg.RunID, "qos": cfg.QoS, "broker": cfg.Broker,
		"release_ns": release, "publish_end_ns": pubEnd, "end_ns": endNs,
		"drain_used_s":    float64(endNs-pubEnd) / 1e9,
		"generator_cpu_s": genCPU, "client_host_cpu_pct": hostUtil,
		"subscribers": cfg.Subscribers, "shared_group": cfg.SharedGroup,
		"duplicates": dups, "mqtt_dup_flag": mqttDup, "late": late, "late_threshold_s": cfg.LateS,
		"foreign": foreign, "workloads": outs,
	}
	b, err := json.MarshalIndent(sum, "", " ")
	if err != nil {
		// A statistic was undefined (NaN/Inf), e.g. no message inside the measurement
		// window after the subscriber was disconnected: write it as null instead.
		b, err = json.MarshalIndent(jsonSafe(reflect.ValueOf(sum)), "", " ")
		if err != nil {
			fmt.Fprintln(os.Stderr, "summary:", err)
			os.Exit(3)
		}
	}
	os.WriteFile(filepath.Join(cfg.OutDir, "summary.json"), b, 0o644)

	if cfg.RawLogs {
		f, _ := os.Create(filepath.Join(cfg.OutDir, "pub.csv.gz"))
		gz := gzip.NewWriter(f)
		bw := bufio.NewWriterSize(gz, 1<<20)
		bw.WriteString("pub,seq,app_ns,call_ns,write_ns,ack_ns,resent\n")
		for _, rt := range wls {
			for _, ps := range rt.pubs {
				for i, m := range ps.msgs {
					fmt.Fprintf(bw, "%d,%d,%d,%d,%d,%d,%d\n", ps.idx, i, ps.sched[i], m.CallNs, m.WriteNs, m.AckNs, m.Resent)
				}
			}
		}
		bw.Flush()
		gz.Close()
		f.Close()
	}
	fmt.Printf("EVENT done %d\n", endNs)
}

// ---------------- record ----------------

func record(args []string) {
	fs := flag.NewFlagSet("record", flag.ExitOnError)
	broker := fs.String("broker", "127.0.0.1:1883", "broker host:port")
	filter := fs.String("filter", "v1/#", "topic filter")
	secs := fs.Float64("seconds", 600, "recording duration")
	out := fs.String("out", "trace.csv", "output CSV")
	fs.Parse(args)
	f, err := os.Create(*out)
	if err != nil {
		die("%v", err)
	}
	w := bufio.NewWriter(f)
	w.WriteString("t_ns,topic,qos,retain,size\n")
	var mu sync.Mutex
	var n int64
	c := NewClient(ClientOpts{Addr: *broker, ClientID: "mqbench-rec-" + uuid4()[:8], CleanSession: true,
		Subs: []SubSpec{{Filter: *filter, QoS: 2}},
		OnMessage: func(m *Message) {
			if m.Retain {
				return // retained replay at subscribe time is not live traffic
			}
			mu.Lock()
			fmt.Fprintf(w, "%d,%s,%d,%d,%d\n", m.RecvNs, m.Topic, m.QoS, 0, len(m.Payload))
			n++
			mu.Unlock()
		}})
	if err := c.Connect(); err != nil {
		die("connect: %v", err)
	}
	time.Sleep(time.Duration(*secs * float64(time.Second)))
	c.Close()
	mu.Lock()
	w.Flush()
	f.Close()
	fmt.Printf("recorded %d messages\n", n)
	mu.Unlock()
}

func main() {
	if len(os.Args) < 2 {
		die("usage: mqbench run -config run.json | record ... | version")
	}
	switch os.Args[1] {
	case "run":
		fs := flag.NewFlagSet("run", flag.ExitOnError)
		cfg := fs.String("config", "run.json", "run configuration")
		fs.Parse(os.Args[2:])
		run(*cfg)
	case "record":
		record(os.Args[2:])
	case "version":
		fmt.Println(version)
	default:
		die("unknown command %q", os.Args[1])
	}
}

// jsonSafe converts v into plain maps and slices, replacing NaN and Inf by nil,
// so that encoding/json can write it. Struct fields follow their json tags.
func jsonSafe(v reflect.Value) any {
	switch v.Kind() {
	case reflect.Invalid:
		return nil
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		return jsonSafe(v.Elem())
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil
		}
		return f
	case reflect.Map:
		if v.IsNil() {
			return nil
		}
		m := make(map[string]any, v.Len())
		it := v.MapRange()
		for it.Next() {
			m[fmt.Sprint(it.Key().Interface())] = jsonSafe(it.Value())
		}
		return m
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			return nil
		}
		out := make([]any, v.Len())
		for i := range out {
			out[i] = jsonSafe(v.Index(i))
		}
		return out
	case reflect.Struct:
		m := map[string]any{}
		t := v.Type()
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() {
				continue
			}
			name, omit := f.Name, false
			if tag := f.Tag.Get("json"); tag != "" {
				parts := strings.Split(tag, ",")
				if parts[0] == "-" {
					continue
				}
				if parts[0] != "" {
					name = parts[0]
				}
				for _, p := range parts[1:] {
					omit = omit || p == "omitempty"
				}
			}
			fv := v.Field(i)
			if omit && (fv.IsZero() || ((fv.Kind() == reflect.Map || fv.Kind() == reflect.Slice) && fv.Len() == 0)) {
				continue
			}
			m[name] = jsonSafe(fv)
		}
		return m
	default:
		return v.Interface()
	}
}
