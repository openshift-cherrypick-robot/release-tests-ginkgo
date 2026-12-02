package tlsscanner

import "testing"

func TestParseFIPSEnabled(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in      string
		enabled bool
		ok      bool
	}{
		{in: "1", enabled: true, ok: true},
		{in: "1\n", enabled: true, ok: true},
		{in: " 0\n", enabled: false, ok: true},
		{in: "0", enabled: false, ok: true},
		{in: "", ok: false},
		{in: "true", ok: false},
		{in: "2", ok: false},
	}
	for _, tc := range cases {
		got, err := parseFIPSEnabled(tc.in)
		if tc.ok && err != nil {
			t.Errorf("parseFIPSEnabled(%q) error = %v", tc.in, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("parseFIPSEnabled(%q) expected error", tc.in)
		}
		if got != tc.enabled {
			t.Errorf("parseFIPSEnabled(%q) = %v, want %v", tc.in, got, tc.enabled)
		}
	}
}
