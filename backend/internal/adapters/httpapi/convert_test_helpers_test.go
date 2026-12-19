package httpapi

import (
	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
)

func boolPtr(b bool) *bool { return &b }

func genNodePatch(dns []string) gen.NodePatch {
	return gen.NodePatch{DnsServers: &dns}
}

func genSettingsPatch(dns []string) gen.SettingsPatch {
	strategy := gen.SettingsPatchDnsStrategyIpv4Only
	timeout := 2500
	return gen.SettingsPatch{
		DnsServers:      &dns,
		DnsStrategy:     &strategy,
		DnsDisableCache: boolPtr(true),
		DnsTimeoutMs:    &timeout,
	}
}
