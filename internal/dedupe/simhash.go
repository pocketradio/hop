package dedupe

import (
	"fmt"
	"hash/fnv"
	"regexp"
	"strings"
)

var tags = regexp.MustCompile(`<[^>]+>`)

func SimHash(body []byte) uint64 {
	text := strings.Fields(strings.ToLower(tags.ReplaceAllString(string(body), " ")))
	var weights [64]int
	for _, token := range text {
		hash := fnv.New64a()
		_, _ = hash.Write([]byte(token))
		value := hash.Sum64()
		for bit := 0; bit < 64; bit++ {
			if value&(uint64(1)<<bit) != 0 {
				weights[bit]++
			} else {
				weights[bit]--
			}
		}
	}
	var result uint64
	for bit, weight := range weights {
		if weight > 0 {
			result |= uint64(1) << bit
		}
	}
	return result
}

func Encode(value uint64) string {
	return fmt.Sprintf("%016x", value)
}

func Distance(left, right uint64) int {
	value := left ^ right
	count := 0
	for value != 0 {
		value &= value - 1
		count++
	}
	return count
}
