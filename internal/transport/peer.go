package transport

import (
	"bufio"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type Peer struct {
	addr    string
	mu      sync.Mutex
	queue   [][]byte
	latest  []byte
	signal  chan struct{}
	delayNs atomic.Int64
	stopCh  chan struct{}
}

func NewPeer(addr string) *Peer {
	p := &Peer{
		addr:   addr,
		signal: make(chan struct{}, 1),
		stopCh: make(chan struct{}),
	}
	go p.loop()
	return p
}

func (p *Peer) SetDelay(d time.Duration) {
	p.delayNs.Store(int64(d))
}

func (p *Peer) Send(data []byte) {
	cp := make([]byte, len(data))
	copy(cp, data)
	p.mu.Lock()
	if len(p.queue) < 8192 {
		p.queue = append(p.queue, cp)
	}
	p.mu.Unlock()
	p.notify()
}

func (p *Peer) SendCoalesced(data []byte) {
	cp := make([]byte, len(data))
	copy(cp, data)
	p.mu.Lock()
	p.latest = cp
	p.mu.Unlock()
	p.notify()
}

func (p *Peer) Close() {
	close(p.stopCh)
}

func (p *Peer) notify() {
	select {
	case p.signal <- struct{}{}:
	default:
	}
}

func (p *Peer) take() [][]byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	batch := p.queue
	p.queue = nil
	if p.latest != nil {
		batch = append(batch, p.latest)
		p.latest = nil
	}
	return batch
}

func (p *Peer) loop() {
	var conn net.Conn
	var writer *bufio.Writer
	var nextDial time.Time
	defer func() {
		if conn != nil {
			conn.Close()
		}
	}()
	for {
		select {
		case <-p.stopCh:
			return
		case <-p.signal:
		}
		for {
			batch := p.take()
			if len(batch) == 0 {
				break
			}
			if d := time.Duration(p.delayNs.Load()); d > 0 {
				time.Sleep(d)
			}
			if conn == nil {
				if time.Now().Before(nextDial) {
					continue
				}
				c, err := net.DialTimeout("tcp", p.addr, 500*time.Millisecond)
				if err != nil {
					nextDial = time.Now().Add(200 * time.Millisecond)
					continue
				}
				conn = c
				writer = bufio.NewWriter(conn)
			}
			if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
				conn.Close()
				conn = nil
				continue
			}
			ok := true
			for _, m := range batch {
				if _, err := writer.Write(m); err != nil {
					ok = false
					break
				}
				if err := writer.WriteByte('\n'); err != nil {
					ok = false
					break
				}
			}
			if ok {
				if err := writer.Flush(); err != nil {
					ok = false
				}
			}
			if !ok {
				conn.Close()
				conn = nil
			}
		}
	}
}
