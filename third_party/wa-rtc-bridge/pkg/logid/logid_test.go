package logid

import "testing"

func TestHash(t *testing.T) {
	// sha256("4917312345678") = 4f3bafed…; stable across runs and builds.
	if got := Hash("4917312345678"); got != "4f3bafed" {
		t.Errorf("Hash = %q", got)
	}
	if Hash("4917312345678") == Hash("4917312345679") {
		t.Error("two numbers share a pseudonym")
	}
}

func TestMask(t *testing.T) {
	pn := "pn-" + Hash("4917312345678")
	for _, c := range []struct{ in, want string }{
		{"@whatsapp_4917312345678:example.com", "@whatsapp_" + pn + ":example.com"},
		{"_@whatsapp_4917312345678:example.com_WAVOICE_m.call", "_@whatsapp_" + pn + ":example.com_WAVOICE_m.call"},
		{"@whatsapp_4917312345678:example.com:WAVOICE", "@whatsapp_" + pn + ":example.com:WAVOICE"},
		{"@whatsapp_lid-123456789012345:example.com", "@whatsapp_lid-123456789012345:example.com"},
		{"4917312345678", pn},
		{"@bob2:example.com_DEVICE123456_m.call", "@bob2:example.com_DEVICE123456_m.call"}, // 6 digits stay
		{"@a1234567:x", "@a" + "pn-" + Hash("1234567") + ":x"},
		{"", ""},
	} {
		if got := Mask(c.in); got != c.want {
			t.Errorf("Mask(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}
