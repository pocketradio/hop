package crawler

import "testing"

func TestNormalize(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "canonicalizes host port fragment and tracking", in: "HTTP://Example.COM:80/a?b=2&utm_source=x&a=1#top", want: "http://example.com/a?a=1&b=2"},
		{name: "adds root path", in: "https://example.com", want: "https://example.com/"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u, err := Normalize(tt.in, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := u.String(); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}
