package point

import "fmt"

type Path string

func ParsePath(s string) (Path, error) {
	if s == "" {
		return "", fmt.Errorf("empty field name")
	}
	return Path(s), nil
}
func (p Path) Extract(fields map[string]Value) (Value, bool) {
	v, ok := fields[string(p)]
	return v, ok
}
