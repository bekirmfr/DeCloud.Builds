package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const announceRetry = 30 * time.Second

// announce tells the host, then the orchestrator, that this relay is up. The
// host opens port 51820 to it; only then can the orchestrator send nodes here.
//
// It does so at every start, not once per VM: the host's rules may be gone, and
// the node agent uses this message to restore the customers' ports.
func announce(ctx context.Context, cfg config, id identity, agent *nodeAgent) {
	client := &http.Client{Timeout: 15 * time.Second}
	tell := func(who, url, token string, body any) bool {
		for {
			code, err := post(ctx, client, url, token, body)
			switch {
			case err != nil:
				log.Printf("Telling the %s failed: %v", who, err)
			case code == http.StatusOK:
				log.Printf("The %s knows this relay is up", who)
				return true
			case code == http.StatusUnauthorized || code == http.StatusForbidden:
				log.Printf("The %s refused this relay (HTTP %d); not asking again", who, code)
				return false
			default:
				log.Printf("Telling the %s failed: HTTP %d", who, code)
			}
			if !sleep(ctx, announceRetry) {
				return false
			}
		}
	}

	if !tell("node agent", agent.baseURL+"/api/relay/nat-ready",
		sign(cfg.HostMachineID, cfg.VMID+":"+agent.localIP),
		map[string]any{"vmId": cfg.VMID, "vmIp": agent.localIP}) {
		return
	}
	tell("orchestrator", strings.TrimSuffix(cfg.OrchestratorURL, "/")+"/api/relay/register-callback",
		sign(id.key.String(), cfg.NodeID+":"+cfg.VMID),
		map[string]any{
			"nodeId":             cfg.NodeID,
			"relayVmId":          cfg.VMID,
			"wireGuardPublicKey": id.key.PublicKey().String(),
			"wireGuardEndpoint":  net.JoinHostPort(cfg.PublicIP, strconv.Itoa(tunnelPort)),
			"relaySubnet":        id.subnet,
			"tunnelIp":           id.tunnelIP().String(),
		})
}

func sign(secret, message string) string {
	h := hmac.New(sha256.New, []byte(secret))
	fmt.Fprint(h, message)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func post(ctx context.Context, client *http.Client, url, token string, body any) (int, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Relay-Token", token)
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}
