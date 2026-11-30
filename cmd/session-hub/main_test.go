package main

import "testing"

func TestDefaultHubBaseURL(t *testing.T) {
	cases := []struct {
		name         string
		publicAddr   string
		internalAddr string
		want         string
	}{
		{"single listener (loopback)", "127.0.0.1:8787", "", "http://127.0.0.1:8787"},
		{"single listener (port-only addr)", ":8787", "", "http://127.0.0.1:8787"},
		{"single listener (wildcard addr kept)", "0.0.0.0:8787", "", "http://0.0.0.0:8787"},
		{"split mode derives from internal listener", "127.0.0.1:8787", "127.0.0.1:8788", "http://127.0.0.1:8788"},
		{"split mode (port-only addr)", ":8787", ":8788", "http://127.0.0.1:8788"},
		{"split mode (wildcard host kept)", "0.0.0.0:8787", "0.0.0.0:8788", "http://0.0.0.0:8788"},
		{"split mode (ipv6)", "[::]:8787", "[::]:8788", "http://[::]:8788"},
		{"split mode ignores blank internal addr", "127.0.0.1:8787", "  ", "http://127.0.0.1:8787"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := defaultHubBaseURL(tc.publicAddr, tc.internalAddr); got != tc.want {
				t.Errorf("defaultHubBaseURL(%q, %q) = %q, want %q", tc.publicAddr, tc.internalAddr, got, tc.want)
			}
		})
	}
}

func TestValidateInternalHubURL(t *testing.T) {
	cases := []struct {
		name         string
		hubURL       string
		internalAddr string
		wantErr      bool
	}{
		{"explicit URL on the internal port", "http://session-hub.svc:8788", "0.0.0.0:8788", false},
		{"explicit URL on the internal port (port-only listener)", "http://session-hub.svc:8788", ":8788", false},
		{"scheme default http port matches listener on :80", "http://session-hub.svc", "0.0.0.0:80", false},
		{"scheme default https port does not match listener on :8788", "https://session-hub.svc", "0.0.0.0:8788", true},
		{"URL on the public port is rejected", "http://session-hub.svc:8787", "0.0.0.0:8788", true},
		{"URL without port cannot match listener on :8788", "http://session-hub.svc:8788", "0.0.0.0:80", true},
		{"URL pointing at the public listener is rejected", "http://session-hub.svc:8787", "0.0.0.0:8788", true},
		{"empty hub URL rejected with parse error", " ", "0.0.0.0:8788", true},
		{"unparseable listen addr does not block startup", "http://session-hub.svc:8788", "not-an-addr", false},
		{"unparseable hub URL is rejected", "http://host:notaport", "0.0.0.0:8788", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateInternalHubURL(tc.hubURL, tc.internalAddr)
			if (err != nil) != tc.wantErr {
				t.Errorf("validateInternalHubURL(%q, %q) err = %v, wantErr %v", tc.hubURL, tc.internalAddr, err, tc.wantErr)
			}
		})
	}
}
