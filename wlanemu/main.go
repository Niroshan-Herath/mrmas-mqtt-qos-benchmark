// wlanemu: user-space emulation of an infrastructure-mode IEEE 802.11 LAN
// between a client station and a broker station, for TCP connections.
//
// Every TCP read (at most one MSS) is a frame. A frame from the client
// station to the broker is transmitted twice on one shared channel
// (client -> AP, AP -> broker), as station-to-station traffic is relayed by
// the access point; the reverse direction likewise. Each transmission
// opportunity (TXOP) costs channel access (DIFS + random backoff in
// [0, CW] slots) + PHY/MAC overhead (preamble, SIFS, block ack) + payload
// airtime at the PHY rate. Frames that reach a transmitter while its
// previous TXOP has not started are aggregated into it (A-MPDU, <= 64 KiB).
// A TXOP fails with probability -fer and is retried with doubled CW (up to
// 7 retries), as 802.11 MAC retransmission does; nothing is dropped at TCP
// level. An optional background station sends Poisson traffic of -bg Mbit/s
// to the AP (one transmission per frame), contending for the same channel.
//
// The channel is simulated on a virtual clock that is advanced in real time:
// an event loop schedules each frame's delivery and writes it to the
// destination socket at that time.
package main

import (
	"container/heap"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
)

var (
	listen  = flag.String("listen", "127.0.0.1:2883", "address clients connect to")
	target  = flag.String("target", "127.0.0.1:1883", "broker address(es), comma-separated: new connections go round-robin to the first reachable one (like a Docker Swarm routing mesh)")
	phy     = flag.Float64("phy", 200, "PHY data rate, Mbit/s")
	ovhUs   = flag.Float64("ovh", 88, "per-TXOP PHY/MAC overhead (preamble+SIFS+BlockAck), us")
	difsUs  = flag.Float64("difs", 34, "DIFS, us")
	slotUs  = flag.Float64("slot", 9, "slot time, us")
	cwMin   = flag.Int("cw", 15, "minimum contention window (slots)")
	fer     = flag.Float64("fer", 0, "TXOP failure probability (interference)")
	bgMbps  = flag.Float64("bg", 0, "background station load, Mbit/s")
	maxAgg  = flag.Int("agg", 65535, "maximum A-MPDU size, bytes")
	stackUs = flag.Float64("stack", 30, "per-hop driver/stack latency, us")
	statsF  = flag.String("stats", "", "write channel statistics here on SIGTERM-free exit (every 5 s)")
)

const (
	txClient     = 0
	txBroker     = 1
	txAPtoClient = 2
	txAPtoBroker = 3
	txBG         = 4
)

type frame struct {
	data []byte
	dst  *endpoint // nil for background frames
	hop  int       // 1 = station to AP, 2 = AP to destination station
	next int       // transmitter for hop 2
}

type event struct {
	t   float64
	seq uint64
	f   func()
}
type evHeap []event

func (h evHeap) Len() int { return len(h) }
func (h evHeap) Less(i, j int) bool {
	if h[i].t != h[j].t {
		return h[i].t < h[j].t
	}
	return h[i].seq < h[j].seq // FIFO for equal times: keeps byte order
}
func (h evHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *evHeap) Push(x interface{}) { *h = append(*h, x.(event)) }
func (h *evHeap) Pop() interface{}   { o := *h; n := len(o); x := o[n-1]; *h = o[:n-1]; return x }

type endpoint struct {
	mu    sync.Mutex
	cond  *sync.Cond
	q     [][]byte
	conn  net.Conn
	alive bool
}

func newEndpoint(c net.Conn) *endpoint {
	e := &endpoint{conn: c, alive: true}
	e.cond = sync.NewCond(&e.mu)
	go func() {
		for {
			e.mu.Lock()
			for len(e.q) == 0 && e.alive {
				e.cond.Wait()
			}
			if len(e.q) == 0 {
				e.mu.Unlock()
				return
			}
			b := e.q[0]
			e.q = e.q[1:]
			e.mu.Unlock()
			if b == nil {
				if tc, ok := e.conn.(*net.TCPConn); ok {
					tc.CloseWrite()
				}
				return
			}
			if _, err := e.conn.Write(b); err != nil {
				return
			}
		}
	}()
	return e
}

func (e *endpoint) push(b []byte) {
	e.mu.Lock()
	e.q = append(e.q, b)
	e.cond.Signal()
	e.mu.Unlock()
}

func (e *endpoint) close() {
	e.mu.Lock()
	e.alive = false
	e.cond.Signal()
	e.mu.Unlock()
}

// ---------------- channel ----------------
// Transmitters: client station, broker station, the AP's queue towards the
// client, the AP's queue towards the broker, and the background station.
const nTx = 5

type channel struct {
	mu       sync.Mutex
	efd      int     // eventfd that wakes the loop when an earlier event is added
	nextWake float64 // when the loop will next wake (virtual ns)
	evs      evHeap
	seq      uint64
	t0       time.Time
	q        [nTx][]*frame
	retry    [nTx]int
	busy     bool
	// statistics
	airNs, txops, retries, frames, aggBytes float64
}

func (ch *channel) now() float64 { return float64(time.Since(ch.t0).Nanoseconds()) }

func (ch *channel) at(t float64, f func()) {
	ch.seq++
	heap.Push(&ch.evs, event{t, ch.seq, f})
	if t < ch.nextWake {
		ch.nextWake = t
		var one = [8]byte{1}
		syscall.Write(ch.efd, one[:])
	}
}

// enqueue puts a frame on a transmitter's queue and starts channel access
// if the channel is idle.
func (ch *channel) enqueue(tx int, fr *frame, t float64) {
	ch.q[tx] = append(ch.q[tx], fr)
	if !ch.busy {
		ch.contend(t)
	}
}

// contend: DIFS + random backoff, then one backlogged transmitter wins and
// sends everything it has queued (up to -agg bytes) in one TXOP.
func (ch *channel) contend(t float64) {
	var cand []int
	for i := 0; i < nTx; i++ {
		if len(ch.q[i]) > 0 {
			cand = append(cand, i)
		}
	}
	if len(cand) == 0 {
		ch.busy = false
		return
	}
	ch.busy = true
	cw := *cwMin
	win := cand[rand.Intn(len(cand))]
	for r := 0; r < ch.retry[win]; r++ {
		cw = cw*2 + 1
	}
	if cw > 1023 {
		cw = 1023
	}
	start := t + (*difsUs+float64(rand.Intn(cw+1))**slotUs)*1e3
	ch.at(start, func() { ch.transmit(win, start) })
}

func (ch *channel) transmit(tx int, start float64) {
	q := ch.q[tx]
	n, bytes := 0, 0
	for n < len(q) && (n == 0 || bytes+len(q[n].data) <= *maxAgg) {
		bytes += len(q[n].data)
		n++
	}
	batch := q[:n]
	end := start + *ovhUs*1e3 + float64(bytes*8) / *phy * 1e3
	ch.airNs += end - start
	ch.txops++
	ch.aggBytes += float64(bytes)
	ch.at(end, func() {
		if *fer > 0 && ch.retry[tx] < 7 && rand.Float64() < *fer {
			ch.retries++
			ch.retry[tx]++ // frames stay queued; next access uses a doubled CW
			ch.contend(end)
			return
		}
		ch.retry[tx] = 0
		ch.q[tx] = ch.q[tx][n:]
		arrive := end + *stackUs*1e3
		for _, fr := range batch {
			ch.frames++
			fr := fr
			switch {
			case fr.dst == nil: // background traffic leaves via the AP's wired port
			case fr.hop == 1:
				fr.hop = 2
				ch.at(arrive, func() { ch.enqueue(fr.next, fr, arrive) })
			default:
				ch.at(arrive, func() { fr.dst.push(fr.data) })
			}
		}
		ch.contend(end)
	})
}

// loop executes due events. Go's runtime timers have about 1 ms resolution
// when the process is idle, so the loop sleeps with nanosleep(2) on a locked
// OS thread instead, waking at least every -poll microseconds.
func (ch *channel) loop() {
	runtime.LockOSThread()
	syscall.RawSyscall(syscall.SYS_PRCTL, 29 /* PR_SET_TIMERSLACK */, 1, 0)
	var buf [8]byte
	for {
		ch.mu.Lock()
		now := ch.now()
		for ch.evs.Len() > 0 && ch.evs[0].t <= now {
			e := heap.Pop(&ch.evs).(event)
			e.f()
		}
		wait := 1e9
		if ch.evs.Len() > 0 && ch.evs[0].t-now < wait {
			wait = ch.evs[0].t - now
		}
		ch.nextWake = now + wait
		ch.mu.Unlock()
		if wait > 0 {
			var fds syscall.FdSet
			fds.Bits[ch.efd/64] |= 1 << (uint(ch.efd) % 64)
			tv := syscall.NsecToTimeval(int64(wait))
			if wait < 1000 {
				tv = syscall.Timeval{Usec: 1}
			}
			n, _ := syscall.Select(ch.efd+1, &fds, nil, nil, &tv)
			if n > 0 {
				syscall.Read(ch.efd, buf[:])
			}
		}
	}
}

func (ch *channel) do(f func()) {
	ch.mu.Lock()
	f()
	ch.mu.Unlock()
}

func main() {
	flag.Parse()
	efd, _, e := syscall.RawSyscall(syscall.SYS_EVENTFD2, 0, syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if e != 0 {
		log.Fatal(e)
	}
	ch := &channel{t0: time.Now(), efd: int(efd), nextWake: 0}
	go ch.loop()
	if *bgMbps > 0 {
		go func() {
			rate := *bgMbps * 1e6 / 8 / 1500 // frames per second
			for {
				time.Sleep(time.Duration(rand.ExpFloat64() / rate * 1e9))
				fr := &frame{data: make([]byte, 1500), hop: 1}
				ch.do(func() { ch.enqueue(txBG, fr, ch.now()) })
			}
		}()
	}
	if *statsF != "" {
		go func() {
			for {
				time.Sleep(5 * time.Second)
				var out string
				ch.do(func() {
					el := ch.now()
					out = fmt.Sprintf("{\"elapsed_s\": %.1f, \"airtime_frac\": %.4f, \"txops\": %.0f, \"retries\": %.0f, \"frames\": %.0f, \"mean_txop_bytes\": %.0f}\n",
						el/1e9, ch.airNs/el, ch.txops, ch.retries, ch.frames, ch.aggBytes/math.Max(1, ch.txops))
				})
				os.WriteFile(*statsF, []byte(out), 0o644)
			}
		}()
	}
	targets := strings.Split(*target, ",")
	rr := 0
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			continue
		}
		rr++
		go func(c net.Conn, first int) {
			var b net.Conn
			var err error
			for k := 0; k < len(targets); k++ {
				b, err = net.DialTimeout("tcp", targets[(first+k)%len(targets)], 2*time.Second)
				if err == nil {
					break
				}
			}
			if err != nil {
				c.Close()
				return
			}
			c.(*net.TCPConn).SetNoDelay(true)
			b.(*net.TCPConn).SetNoDelay(true)
			ec, eb := newEndpoint(c), newEndpoint(b)
			pipe := func(from net.Conn, to *endpoint, src, next int, other *endpoint) {
				buf := make([]byte, 1460)
				for {
					n, err := from.Read(buf)
					if n > 0 {
						fr := &frame{data: append([]byte(nil), buf[:n]...), dst: to, hop: 1, next: next}
						ch.do(func() { ch.enqueue(src, fr, ch.now()) })
					}
					if err != nil {
						// propagate the close after frames still on the channel are delivered
						ch.do(func() { ch.at(ch.now()+500e6, func() { to.push(nil) }) })
						return
					}
				}
			}
			go pipe(c, eb, txClient, txAPtoBroker, ec)
			go pipe(b, ec, txBroker, txAPtoClient, eb)
		}(c, rr)
	}
}
