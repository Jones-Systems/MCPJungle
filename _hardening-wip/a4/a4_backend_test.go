package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"testing"
)

func TestA4Backend(t *testing.T) {
	if os.Getenv("A4_BACKEND") != "1" {
		return
	}
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(sc.Bytes(), &req) != nil || len(req.ID) == 0 {
			continue
		}
		res := `{}`
		if req.Method == "initialize" {
			res = `{"protocolVersion":"2025-03-26","serverInfo":{"name":"f","version":"1"},"capabilities":{"tools":{}}}`
		}
		if req.Method == "tools/list" {
			res = `{"tools":[{"name":"echo","inputSchema":{"type":"object"}}]}`
		}
		fmt.Printf("{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":%s}\n", req.ID, res)
	}
	os.Exit(0)
}
