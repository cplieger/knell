// Package wirespec is the wiregen registry of tocsin's API table: the
// generator writes the OpenAPI document and its reference from it, and the
// freshness test compares the committed files with it. Build time only: the
// server binary never imports it.
package wirespec

import (
	"github.com/cplieger/go/httpwire"
	"github.com/cplieger/go/wiregen/v3"
	"go.escarcelle.dev/tocsin/internal/webapi"
)

// The generated files, relative to the module root.
const (
	DocumentFile      = "docs/openapi.json"
	ReferenceHTML     = "docs/api-reference.html"
	ReferenceMarkdown = "docs/api-reference.md"
)

// Registry answers the registry of tocsin's derived table.
func Registry() (*wiregen.Registry, error) {
	d, err := httpwire.Derive(webapi.Table(), webapi.GuardCodes)
	if err != nil {
		return nil, err
	}
	return &wiregen.Registry{Table: d, OpenAPI: wiregen.OpenAPIInfo{
		Title:       "tocsin",
		Description: "The ping API a watched job calls each time it runs.",
	}}, nil
}
