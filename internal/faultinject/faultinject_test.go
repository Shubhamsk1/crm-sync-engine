package faultinject

import "testing"

func TestGuard(t *testing.T) {
	if err := Guard("prod", "kill"); err == nil {
		t.Fatal("prod must refuse")
	}
	if err := Guard("", "kill"); err == nil {
		t.Fatal("empty env must refuse")
	}
	if err := Guard("local", "kill"); err != nil {
		t.Fatal(err)
	}
	if err := Guard("prod", ""); err != nil {
		t.Fatal(err)
	}
}
