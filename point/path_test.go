package point

import "testing"

func TestLiteralPath(t *testing.T) {
	p, e := ParsePath("sensor.temperature")
	if e != nil {
		t.Fatal(e)
	}
	v, ok := p.Extract(map[string]Value{"sensor.temperature": NewInt(2)})
	if !ok || v.I != 2 {
		t.Fatal(v)
	}
}
