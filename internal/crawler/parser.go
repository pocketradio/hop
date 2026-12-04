package crawler

import (
	"net/url"
	"strings"

	"golang.org/x/net/html"
)

type Document struct {
	Title      string
	TextLength int
	Links      []*url.URL
}

func Parse(body []byte, pageURL *url.URL) (Document, error) {
	root, err := html.Parse(strings.NewReader(string(body)))
	if err != nil {
		return Document{}, err
	}
	doc := Document{}
	var walk func(*html.Node, bool)
	walk = func(node *html.Node, hidden bool) {
		if node.Type == html.ElementNode && (node.Data == "script" || node.Data == "style") {
			hidden = true
		}
		if node.Type == html.ElementNode && node.Data == "title" && node.FirstChild != nil {
			doc.Title = strings.TrimSpace(node.FirstChild.Data)
		}
		if node.Type == html.ElementNode && node.Data == "a" {
			for _, attr := range node.Attr {
				if attr.Key != "href" {
					continue
				}
				link, err := Normalize(attr.Val, pageURL)
				if err == nil {
					doc.Links = append(doc.Links, link)
				}
			}
		}
		if node.Type == html.TextNode && !hidden {
			doc.TextLength += len(strings.TrimSpace(node.Data))
		}
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			walk(child, hidden)
		}
	}
	walk(root, false)
	return doc, nil
}
