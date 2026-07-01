package transport

import (
	"bufio"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"time"
)

var idleTimeout = 60 * time.Second
var replyTimeout = 5 * time.Second

type Inbound struct {
	Data  []byte
	Reply func(any) error
}

type Server struct {
	ln       net.Listener
	requests chan Inbound
}

func NewServer(addr string) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Server{ln: ln, requests: make(chan Inbound, 4096)}, nil
}

func (s *Server) Addr() string {
	return s.ln.Addr().String()
}

func (s *Server) Requests() <-chan Inbound {
	return s.requests
}

func (s *Server) Serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		go s.handleConn(conn)
	}
}

func (s *Server) Close() error {
	return s.ln.Close()
}

func (s *Server) handleConn(conn net.Conn) {
	defer conn.Close()
	var mu sync.Mutex
	reader := bufio.NewReader(conn)
	for {
		if err := conn.SetReadDeadline(time.Now().Add(idleTimeout)); err != nil {
			return
		}
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return
		}
		data := make([]byte, len(line))
		copy(data, line)
		reply := func(v any) error {
			b, err := json.Marshal(v)
			if err != nil {
				return err
			}
			b = append(b, '\n')
			mu.Lock()
			defer mu.Unlock()
			if err := conn.SetWriteDeadline(time.Now().Add(replyTimeout)); err != nil {
				return err
			}
			_, err = conn.Write(b)
			return err
		}
		s.requests <- Inbound{Data: data, Reply: reply}
	}
}
