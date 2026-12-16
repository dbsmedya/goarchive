package config

import "testing"

// TestWindowsDrivePath exercises the Windows password_file rule on every host.
func TestWindowsDrivePath(t *testing.T) {
	for _, tc := range []struct {
		path string
		want bool
	}{
		{`C:\secrets\pw`, true},
		{`c:/secrets/pw`, true},
		{`Z:\pw`, true},
		{`\\server\share\pw`, false},
		{`//server/share/pw`, false},
		{`\/server/share/pw`, false},
		{`/\server\share\pw`, false},
		{`\\?\UNC\server\share\pw`, false},
		{`\\.\UNC\server\share\pw`, false},
		{`\\?\C:\dir\pw`, false},
		{`\\.\C:\dir\pw`, false},
		{`\\?\GLOBALROOT\Device\pw`, false},
		{`//?/UNC/server/share/pw`, false},
		{`\??\C:\dir\pw`, false},
		{`\:\pw`, false},
		{`1:\pw`, false},
		{`\dir\pw`, false},
		{`/dir/pw`, false},
		{`dir\pw`, false},
		{`C:pw`, false},
		{`C:`, false},
		{"", false},
	} {
		if got := windowsDrivePath(tc.path); got != tc.want {
			t.Errorf("windowsDrivePath(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}
}
