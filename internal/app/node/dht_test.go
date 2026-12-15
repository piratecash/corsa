package node

import "testing"

func TestHeadlessDHTRole(t *testing.T) {
	for _, tc := range []struct{ kind, role, want string }{
		{"full", "", "xor"},
		{"full", " OFF ", "off"},
		{"full", "responder", "responder"},
		{"client", "", "off"},
		{"full", "invalid", ""},
	} {
		t.Run(tc.kind+"/"+tc.role, func(t *testing.T) {
			isolatePendingApp(t)
			t.Setenv("CORSA_NODE_TYPE", tc.kind)
			t.Setenv("CORSA_D1_ROLE", tc.role)
			t.Setenv("CORSA_ACCEPT_DM", "")
			a, err := NewFromEnvironment()
			if tc.want == "" {
				if err == nil {
					t.Fatal("invalid role accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(a.service.WaitBackground)
			if got := a.service.DHTStats().Role; got != tc.want || a.xorLookup != (tc.want == "xor") || !a.cfg.Node.DisableDirectMessages {
				t.Fatalf("got %q, findNode=%v, disabled DM=%v", got, a.xorLookup, a.cfg.Node.DisableDirectMessages)
			}
		})
	}
}
