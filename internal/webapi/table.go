package webapi

import (
	"net/http"
	"reflect"
	"slices"

	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/httpwire"
	"github.com/cplieger/knell/internal/config"
)

// schemeBeatToken is the table's one scheme: a beat token from BEAT_TOKENS
// sent as a bearer token.
const schemeBeatToken = "beat_token"

// beatID is a ping's beat id, bounded as config bounds BEATS.
type beatID string

// Bytes bounds a beat id to the ids BEATS admits.
func (beatID) Bytes() (lo, hi int) { return 1, config.MaxBeatIDLen }

// pingParams is a beats.ping path.
type pingParams struct {
	ID beatID `json:"id"`
}

// Table answers knell's API table, every row under /api.
func Table() *httpwire.Table {
	return &httpwire.Table{
		Catalog: catalog,
		Prefix:  "/api",
		Schemes: []httpwire.Scheme{{Name: schemeBeatToken, Kind: httpwire.SchemeBearer}},
		Areas: []httpwire.Area{
			{Name: "beats", Description: "A beat is one watched job; a ping records that the job ran."},
			{Name: "document", Description: "This API's own description: its OpenAPI document, its reference page and its RFC 9727 API catalog."},
		},
		Endpoints: slices.Concat([]httpwire.Endpoint{{
			Name: "beats.ping", Method: http.MethodPost, Path: "/beats/{id}/ping",
			Summary: "Record a ping",
			Description: "Records that the beat's job ran, which re-arms its deadline. " +
				"Send a token from `BEAT_TOKENS` whose line covers the beat as `Authorization: Bearer <token>`. " +
				"The body is ignored and never read. " +
				"A ping that carries `Idempotency-Key`, `Account-Expect` or another release's `Wire-Version` is refused. " +
				"A client past its failed-token limit is answered `too_many_auth_failures` whatever it sent, and a token over its request rate `rate_limited`; " +
				"a refused ping records nothing, except that a throttled ping whose token covers its beat is still recorded within the token's rate.",
			Access: httpwire.Access{Class: httpwire.Key, Schemes: []string{schemeBeatToken}},
			Params: reflect.TypeFor[pingParams](),
			Codes:  []errcode.Code{codeShuttingDown},
		}}, descriptionRows()),
	}
}

// descriptionRows are the API's description rows, served on the API's own
// paths and at /.well-known/api-catalog.
func descriptionRows() []httpwire.Endpoint {
	return []httpwire.Endpoint{
		httpwire.DocumentEndpoint("document.get"),
		httpwire.ReferenceEndpoint("document.reference"),
		httpwire.APICatalogEndpoint("document.api_catalog"),
	}
}

// descriptionBindings bind descriptionRows.
func descriptionBindings() []httpwire.Binding {
	return []httpwire.Binding{
		httpwire.DocumentBinding("document.get"),
		httpwire.ReferenceBinding("document.reference"),
		httpwire.APICatalogBinding("document.api_catalog"),
	}
}
