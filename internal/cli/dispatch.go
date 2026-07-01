package cli

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"time"
)

const (
	dialTimeout = 10 * time.Second
	rwTimeout   = 10 * time.Second
)

func sendJSONLine(addr string, request any, response any) error {
	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.Dial("tcp", addr)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}
	defer conn.Close()

	if err := conn.SetWriteDeadline(time.Now().Add(rwTimeout)); err != nil {
		return err
	}
	b, err := json.Marshal(request)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if _, err := conn.Write(b); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if response == nil {
		return nil
	}

	if err := conn.SetReadDeadline(time.Now().Add(rwTimeout)); err != nil {
		return err
	}
	reader := bufio.NewReader(conn)
	line, err := reader.ReadBytes('\n')
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if err := json.Unmarshal(line, response); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}
	return nil
}
