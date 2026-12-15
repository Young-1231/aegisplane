package egress

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
)

func SafeDialContext(allowLoopback bool) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		if _, err = strconv.Atoi(port); err != nil {
			return nil, err
		}
		check := func(ip net.IP) (netip.Addr, error) {
			a, ok := netip.AddrFromSlice(ip)
			if !ok {
				return netip.Addr{}, fmt.Errorf("invalid IP")
			}
			a = a.Unmap()
			if a.IsLoopback() && allowLoopback {
				return a, nil
			}
			if a.IsLoopback() || a.IsPrivate() || a.IsLinkLocalUnicast() || a.IsLinkLocalMulticast() || a.IsMulticast() || a.IsUnspecified() || a.IsInterfaceLocalMulticast() {
				return netip.Addr{}, fmt.Errorf("blocked address %s", a)
			}
			return a, nil
		}
		if ip := net.ParseIP(strings.Trim(host, "[]")); ip != nil {
			a, ok := netip.AddrFromSlice(ip)
			if !ok {
				return nil, fmt.Errorf("invalid IP literal %s", host)
			}
			a = a.Unmap()
			if !allowLoopback || !a.IsLoopback() {
				return nil, fmt.Errorf("ip literal blocked: %s", a)
			}
			return (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort(a.String(), port))
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, err
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("no IP addresses for %s", host)
		}
		var first netip.Addr
		for i, ip := range ips {
			a, err := check(ip.IP)
			if err != nil {
				return nil, err
			}
			if i == 0 {
				first = a
			}
		}
		return (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort(first.String(), port))
	}
}
