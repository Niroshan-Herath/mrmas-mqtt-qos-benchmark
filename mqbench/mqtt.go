package main

// Minimal MQTT 3.1.1 client (QoS 0/1/2, persistent sessions, reconnect),
// written against the OASIS MQTT 3.1.1 specification using only the Go
// standard library, so that the tool builds offline and cross-compiles for
// linux/arm64 without third-party modules.
//
// Publish semantics follow paho-mqtt: Publish() never blocks. Each message
// is appended to a client-side FIFO; a sender goroutine transmits QoS 0
// messages immediately and QoS 1/2 messages while fewer than Inflight
// messages are unacknowledged (paho's max_inflight_messages, default 20).
// The time a message spends in this FIFO is the publisher-side queueing Q.

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	pCONNECT    = 1
	pCONNACK    = 2
	pPUBLISH    = 3
	pPUBACK     = 4
	pPUBREC     = 5
	pPUBREL     = 6
	pPUBCOMP    = 7
	pSUBSCRIBE  = 8
	pSUBACK     = 9
	pPINGREQ    = 12
	pPINGRESP   = 13
	pDISCONNECT = 14
)

var errDisconnected = errors.New("disconnected")

// Message delivered to a subscriber callback.
type Message struct {
	Topic   string
	Payload []byte
	QoS     byte
	Dup     bool
	Retain  bool
	RecvNs  int64
}

// OutMsg is one outgoing publish and its lifecycle timestamps.
type OutMsg struct {
	Topic   string
	QoS     byte
	Payload []byte
	CallNs  int64 // Publish() called (application timestamp)
	WriteNs int64 // first handed to the socket (0 = never)
	AckNs   int64 // PUBACK (QoS1) / PUBCOMP (QoS2) received (0 = never)
	Resent  int32 // number of DUP retransmissions after reconnect
	pid     uint16
	pkt     []byte
	rel     bool
}

type ClientOpts struct {
	Addr         string
	BindIP       string
	ClientID     string
	CleanSession bool
	KeepAlive    uint16
	Inflight     int
	Reconnect    bool
	OnMessage    func(m *Message)
	OnEvent      func(ev string, ns int64)
	Subs         []SubSpec
	DialTimeout  time.Duration
}

type SubSpec struct {
	Filter string
	QoS    byte
}

type Client struct {
	o ClientOpts

	mu        sync.Mutex
	cond      *sync.Cond
	conn      net.Conn
	w         *bufio.Writer
	connected bool
	connGen   uint64
	nextPid   uint16
	infl      map[uint16]*OutMsg
	awaitRel  map[uint16]bool
	queue     []*OutMsg
	qhead     int
	closed    atomic.Bool
	lastWrite atomic.Int64
	subAckCh  chan struct{}
	senderOn  bool
}

func NewClient(o ClientOpts) *Client {
	if o.Inflight <= 0 {
		o.Inflight = 20
	}
	if o.KeepAlive == 0 {
		o.KeepAlive = 60
	}
	if o.DialTimeout == 0 {
		o.DialTimeout = 10 * time.Second
	}
	c := &Client{o: o, infl: map[uint16]*OutMsg{}, awaitRel: map[uint16]bool{},
		subAckCh: make(chan struct{}, 4)}
	c.cond = sync.NewCond(&c.mu)
	return c
}

func now() int64 { return time.Now().UnixNano() }

func (c *Client) event(ev string) {
	if c.o.OnEvent != nil {
		c.o.OnEvent(ev, now())
	}
}

func encLen(n int) []byte {
	var b []byte
	for {
		d := byte(n % 128)
		n /= 128
		if n > 0 {
			d |= 0x80
		}
		b = append(b, d)
		if n == 0 {
			return b
		}
	}
}

func encStr(s string) []byte {
	b := make([]byte, 2+len(s))
	binary.BigEndian.PutUint16(b, uint16(len(s)))
	copy(b[2:], s)
	return b
}

func packet(hdr byte, body []byte) []byte {
	out := []byte{hdr}
	out = append(out, encLen(len(body))...)
	return append(out, body...)
}

func readPacket(r *bufio.Reader) (byte, []byte, error) {
	h, err := r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	mult, n := 1, 0
	for i := 0; i < 4; i++ {
		d, err := r.ReadByte()
		if err != nil {
			return 0, nil, err
		}
		n += int(d&0x7f) * mult
		if d&0x80 == 0 {
			break
		}
		mult *= 128
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, nil, err
	}
	return h, body, nil
}

// Connect dials, sends CONNECT, waits for CONNACK, resends in-flight
// messages with DUP set and (re)subscribes.
func (c *Client) Connect() error {
	d := net.Dialer{Timeout: c.o.DialTimeout}
	if c.o.BindIP != "" {
		d.LocalAddr = &net.TCPAddr{IP: net.ParseIP(c.o.BindIP)}
	}
	conn, err := d.Dial("tcp", c.o.Addr)
	if err != nil {
		return err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	flags := byte(0)
	if c.o.CleanSession {
		flags |= 0x02
	}
	body := encStr("MQTT")
	body = append(body, 4, flags, byte(c.o.KeepAlive>>8), byte(c.o.KeepAlive))
	body = append(body, encStr(c.o.ClientID)...)
	conn.SetDeadline(time.Now().Add(c.o.DialTimeout))
	if _, err := conn.Write(packet(pCONNECT<<4, body)); err != nil {
		conn.Close()
		return err
	}
	r := bufio.NewReaderSize(conn, 64*1024)
	h, b, err := readPacket(r)
	if err != nil {
		conn.Close()
		return err
	}
	if h>>4 != pCONNACK || len(b) < 2 || b[1] != 0 {
		conn.Close()
		return fmt.Errorf("connack refused: %v", b)
	}
	sessionPresent := b[0]&1 == 1
	conn.SetDeadline(time.Time{})

	c.mu.Lock()
	if !sessionPresent {
		c.awaitRel = map[uint16]bool{}
	}
	c.conn = conn
	c.w = bufio.NewWriterSize(conn, 64*1024)
	c.connected = true
	c.connGen++
	gen := c.connGen
	for _, m := range c.infl { // MQTT 3.1.1 4.4: resend unacknowledged
		if m.rel {
			c.w.Write([]byte{pPUBREL<<4 | 0x02, 2, byte(m.pid >> 8), byte(m.pid)})
		} else {
			p := append([]byte(nil), m.pkt...)
			p[0] |= 0x08
			c.w.Write(p)
			m.Resent++
		}
	}
	c.w.Flush()
	if !c.senderOn {
		c.senderOn = true
		go c.sender()
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	c.event("connack")
	if sessionPresent {
		c.event("session_present")
	}
	go c.readLoop(r, gen)
	go c.pingLoop(gen)
	if len(c.o.Subs) > 0 {
		if err := c.subscribe(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) subscribe() error {
	body := []byte{0, 1}
	for _, s := range c.o.Subs {
		body = append(body, encStr(s.Filter)...)
		body = append(body, s.QoS)
	}
	if err := c.write(packet(pSUBSCRIBE<<4|0x02, body)); err != nil {
		return err
	}
	select {
	case <-c.subAckCh:
		c.event("subscribed")
		return nil
	case <-time.After(15 * time.Second):
		return errors.New("suback timeout")
	}
}

func (c *Client) write(p []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeLocked(p)
}

func (c *Client) writeLocked(p []byte) error {
	if !c.connected {
		return errDisconnected
	}
	if _, err := c.w.Write(p); err != nil {
		return err
	}
	err := c.w.Flush()
	c.lastWrite.Store(now())
	return err
}

func (c *Client) lost(gen uint64) {
	c.mu.Lock()
	if gen != c.connGen || !c.connected {
		c.mu.Unlock()
		return
	}
	c.connected = false
	c.conn.Close()
	c.cond.Broadcast()
	c.mu.Unlock()
	if c.closed.Load() {
		return
	}
	c.event("disconnect")
	if c.o.Reconnect {
		go c.reconnectLoop()
	}
}

func (c *Client) reconnectLoop() {
	back := 100 * time.Millisecond
	for !c.closed.Load() {
		time.Sleep(back + time.Duration(now()%int64(50*time.Millisecond)))
		err := c.Connect()
		if err == nil {
			c.event("reconnected")
			return
		}
		c.event("connect_err:" + strings.NewReplacer(",", ";", "\n", " ", "\r", " ").Replace(err.Error()))
		if back < time.Second {
			back *= 2
		}
	}
}

func (c *Client) pingLoop(gen uint64) {
	iv := time.Duration(c.o.KeepAlive) * time.Second / 2
	t := time.NewTicker(iv)
	defer t.Stop()
	for range t.C {
		c.mu.Lock()
		alive := c.connected && c.connGen == gen
		c.mu.Unlock()
		if !alive || c.closed.Load() {
			return
		}
		if now()-c.lastWrite.Load() > int64(iv) {
			c.write([]byte{pPINGREQ << 4, 0})
		}
	}
}

// sender transmits queued messages, holding QoS1/2 back while the in-flight
// window is full.
func (c *Client) sender() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		for !c.closed.Load() && (!c.connected || c.qhead >= len(c.queue) ||
			(c.queue[c.qhead].QoS > 0 && len(c.infl) >= c.o.Inflight)) {
			c.cond.Wait()
		}
		if c.closed.Load() {
			return
		}
		m := c.queue[c.qhead]
		c.queue[c.qhead] = nil
		c.qhead++
		if c.qhead > 4096 && c.qhead*2 > len(c.queue) {
			c.queue = append([]*OutMsg(nil), c.queue[c.qhead:]...)
			c.qhead = 0
		}
		body := encStr(m.Topic)
		if m.QoS > 0 {
			for {
				c.nextPid++
				if c.nextPid == 0 {
					c.nextPid = 1
				}
				if _, used := c.infl[c.nextPid]; !used {
					break
				}
			}
			m.pid = c.nextPid
			body = append(body, byte(m.pid>>8), byte(m.pid))
		}
		body = append(body, m.Payload...)
		m.pkt = packet(pPUBLISH<<4|m.QoS<<1, body)
		if m.QoS > 0 {
			c.infl[m.pid] = m
		}
		c.w.Write(m.pkt)
		// flush when nothing else is immediately sendable (batches bursts)
		if c.qhead >= len(c.queue) || (c.queue[c.qhead].QoS > 0 && len(c.infl) >= c.o.Inflight) {
			c.w.Flush()
		}
		ts := now()
		m.WriteNs = ts
		c.lastWrite.Store(ts)
	}
}

func (c *Client) readLoop(r *bufio.Reader, gen uint64) {
	for {
		h, b, err := readPacket(r)
		if err != nil {
			c.lost(gen)
			return
		}
		switch h >> 4 {
		case pPUBLISH:
			ts := now()
			qos := (h >> 1) & 3
			tl := int(binary.BigEndian.Uint16(b))
			topic := string(b[2 : 2+tl])
			off := 2 + tl
			var pid uint16
			if qos > 0 {
				pid = binary.BigEndian.Uint16(b[off:])
				off += 2
			}
			m := &Message{Topic: topic, Payload: b[off:], QoS: qos, Dup: h&0x08 != 0, Retain: h&1 != 0, RecvNs: ts}
			deliver := true
			switch qos {
			case 1:
				c.write([]byte{pPUBACK << 4, 2, byte(pid >> 8), byte(pid)})
			case 2:
				c.mu.Lock()
				if c.awaitRel[pid] {
					deliver = false
				}
				c.awaitRel[pid] = true
				c.writeLocked([]byte{pPUBREC << 4, 2, byte(pid >> 8), byte(pid)})
				c.mu.Unlock()
			}
			if deliver && c.o.OnMessage != nil {
				c.o.OnMessage(m)
			}
		case pPUBACK, pPUBCOMP:
			ts := now()
			pid := binary.BigEndian.Uint16(b)
			c.mu.Lock()
			if m := c.infl[pid]; m != nil {
				delete(c.infl, pid)
				m.AckNs = ts
				c.cond.Broadcast()
			}
			c.mu.Unlock()
		case pPUBREC:
			pid := binary.BigEndian.Uint16(b)
			c.mu.Lock()
			if m := c.infl[pid]; m != nil {
				m.rel = true
			}
			c.writeLocked([]byte{pPUBREL<<4 | 0x02, 2, byte(pid >> 8), byte(pid)})
			c.mu.Unlock()
		case pPUBREL:
			pid := binary.BigEndian.Uint16(b)
			c.mu.Lock()
			delete(c.awaitRel, pid)
			c.writeLocked([]byte{pPUBCOMP << 4, 2, byte(pid >> 8), byte(pid)})
			c.mu.Unlock()
		case pSUBACK:
			select {
			case c.subAckCh <- struct{}{}:
			default:
			}
		}
	}
}

// Publish appends a message to the client queue and returns immediately.
func (c *Client) Publish(m *OutMsg) {
	c.mu.Lock()
	c.queue = append(c.queue, m)
	c.cond.Broadcast()
	c.mu.Unlock()
}

// Outstanding returns queued-but-unsent plus unacknowledged messages.
func (c *Client) Outstanding() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue) - c.qhead + len(c.infl)
}

func (c *Client) Close() {
	c.closed.Store(true)
	c.mu.Lock()
	if c.connected {
		c.w.Write([]byte{pDISCONNECT << 4, 0})
		c.w.Flush()
		c.conn.Close()
		c.connected = false
	}
	c.cond.Broadcast()
	c.mu.Unlock()
}
