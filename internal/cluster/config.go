package cluster

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
)

type Node struct {
	ID      string `json:"id"`
	Host    string `json:"host"`
	Port    int    `json:"port"`
	DataDir string `json:"dataDir"`
}

type Config struct {
	Nodes []Node `json:"nodes"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) ByID(id string) (Node, error) {
	for _, n := range c.Nodes {
		if n.ID == id {
			return n, nil
		}
	}
	return Node{}, fmt.Errorf("unknown node: %s", id)
}

func (c *Config) Address(id string) (string, error) {
	n, err := c.ByID(id)
	if err != nil {
		return "", err
	}
	return n.Address(), nil
}

func (n Node) Address() string {
	return net.JoinHostPort(n.Host, strconv.Itoa(n.Port))
}
