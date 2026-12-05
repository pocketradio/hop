package simweb

import (
	"fmt"
	"strconv"
	"strings"
)

func (s *Server) pageURL(host, page int) string {
	return fmt.Sprintf("http://h%03d.%s:%d/p/%d", host, s.cfg.Domain, s.cfg.Port, page)
}

func pageID(path string) (int, bool) {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) != 2 || parts[0] != "p" {
		return 0, false
	}
	id, err := strconv.Atoi(parts[1])
	return id, err == nil && id >= 0
}
