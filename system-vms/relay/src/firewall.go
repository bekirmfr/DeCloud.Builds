package main

import (
	"os"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"golang.org/x/sys/unix"
)

const (
	ctEstablishedOrRel = expr.CtStateBitESTABLISHED | expr.CtStateBitRELATED
	ctStatusDNAT       = 1 << 5 // IPS_DST_NAT
)

// applyFirewall replaces the VM's whole firewall in one step. In nft's words:
//
//	table inet relay {
//	  chain input {      # to this VM
//	    type filter hook input priority filter; policy drop;
//	    iifname "lo" accept
//	    ct state established,related accept
//	    meta l4proto { icmp, icmpv6 } accept
//	    udp dport 51820 accept
//	    tcp dport { 80, 8080 } accept
//	  }
//	  chain forward {    # through this VM: between peers, and to custom ports
//	    type filter hook forward priority filter; policy drop;
//	    ct state established,related accept
//	    iifname "wg-relay-server" oifname "wg-relay-server" accept
//	    ct status dnat accept
//	  }
//	  chain prerouting { # custom ports, never for traffic from the tunnel
//	    type nat hook prerouting priority dstnat; policy accept;
//	    iifname != "wg-relay-server" meta nfproto ipv4 tcp dport 40123 dnat ip to 10.20.1.2:40123
//	  }
//	  chain postrouting { # so that the node answers through this relay
//	    type nat hook postrouting priority srcnat; policy accept;
//	    oifname "wg-relay-server" ct status dnat masquerade
//	  }
//	}
//
// So there is no way from the tunnel to the host's network or the internet.
func applyFirewall(forwards []forward) error {
	c, err := nftables.New()
	if err != nil {
		return err
	}
	table := &nftables.Table{Family: nftables.TableFamilyINet, Name: "relay"}
	// Deleting needs a table to be there, hence add, delete, add.
	c.AddTable(table)
	c.DelTable(table)
	c.AddTable(table)

	chain := func(name string, typ nftables.ChainType, hook *nftables.ChainHook, prio *nftables.ChainPriority, policy nftables.ChainPolicy) func(...[]expr.Any) {
		ch := c.AddChain(&nftables.Chain{Name: name, Table: table, Type: typ, Hooknum: hook, Priority: prio, Policy: &policy})
		return func(parts ...[]expr.Any) {
			var all []expr.Any
			for _, p := range parts {
				all = append(all, p...)
			}
			c.AddRule(&nftables.Rule{Table: table, Chain: ch, Exprs: all})
		}
	}
	accept := []expr.Any{&expr.Verdict{Kind: expr.VerdictAccept}}
	fromTunnel := ifname(expr.MetaKeyIIFNAME, expr.CmpOpEq, tunnelName)
	toTunnel := ifname(expr.MetaKeyOIFNAME, expr.CmpOpEq, tunnelName)
	answers := ctBits(expr.CtKeySTATE, ctEstablishedOrRel)
	forwarded := ctBits(expr.CtKeySTATUS, ctStatusDNAT)

	input := chain("input", nftables.ChainTypeFilter, nftables.ChainHookInput, nftables.ChainPriorityFilter, nftables.ChainPolicyDrop)
	input(ifname(expr.MetaKeyIIFNAME, expr.CmpOpEq, "lo"), accept)
	input(answers, accept)
	input(protocol(unix.IPPROTO_ICMP), accept)
	input(protocol(unix.IPPROTO_ICMPV6), accept)
	input(port(unix.IPPROTO_UDP, tunnelPort), accept)
	input(port(unix.IPPROTO_TCP, webPort), accept)
	input(port(unix.IPPROTO_TCP, apiPort), accept)

	through := chain("forward", nftables.ChainTypeFilter, nftables.ChainHookForward, nftables.ChainPriorityFilter, nftables.ChainPolicyDrop)
	through(answers, accept)
	through(fromTunnel, toTunnel, accept)
	through(forwarded, accept)

	pre := chain("prerouting", nftables.ChainTypeNAT, nftables.ChainHookPrerouting, nftables.ChainPriorityNATDest, nftables.ChainPolicyAccept)
	for _, f := range forwards {
		number := byte(unix.IPPROTO_TCP)
		if f.Protocol == "udp" {
			number = unix.IPPROTO_UDP
		}
		pre(ifname(expr.MetaKeyIIFNAME, expr.CmpOpNeq, tunnelName),
			meta(expr.MetaKeyNFPROTO, expr.CmpOpEq, []byte{unix.NFPROTO_IPV4}),
			port(number, f.Port),
			[]expr.Any{
				&expr.Immediate{Register: 1, Data: f.To.Addr().AsSlice()},
				&expr.Immediate{Register: 2, Data: binaryutil.BigEndian.PutUint16(f.To.Port())},
				&expr.NAT{Type: expr.NATTypeDestNAT, Family: unix.NFPROTO_IPV4, RegAddrMin: 1, RegProtoMin: 2},
			})
	}

	post := chain("postrouting", nftables.ChainTypeNAT, nftables.ChainHookPostrouting, nftables.ChainPriorityNATSource, nftables.ChainPolicyAccept)
	post(toTunnel, forwarded, []expr.Any{&expr.Masq{}})

	if err := c.Flush(); err != nil {
		return err
	}
	// Forwarding goes on only once the rules above are in force.
	return os.WriteFile("/proc/sys/net/ipv4/ip_forward", []byte("1"), 0o644)
}

func meta(key expr.MetaKey, op expr.CmpOp, value []byte) []expr.Any {
	return []expr.Any{
		&expr.Meta{Key: key, Register: 1},
		&expr.Cmp{Op: op, Register: 1, Data: value},
	}
}

func ifname(key expr.MetaKey, op expr.CmpOp, name string) []expr.Any {
	value := make([]byte, unix.IFNAMSIZ)
	copy(value, name)
	return meta(key, op, value)
}

func protocol(number byte) []expr.Any {
	return meta(expr.MetaKeyL4PROTO, expr.CmpOpEq, []byte{number})
}

func port(proto byte, port uint16) []expr.Any {
	return append(protocol(proto),
		// The destination port is at offset 2 in both TCP and UDP.
		&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
		&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.BigEndian.PutUint16(port)})
}

// ctBits matches when any of the bits is set.
func ctBits(key expr.CtKey, bits uint32) []expr.Any {
	return []expr.Any{
		&expr.Ct{Key: key, Register: 1},
		&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 4,
			Mask: binaryutil.NativeEndian.PutUint32(bits), Xor: make([]byte, 4)},
		&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: make([]byte, 4)},
	}
}
