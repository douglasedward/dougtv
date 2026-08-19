package telemetry

import (
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func Middleware(next http.Handler) http.Handler {
	return otelhttp.NewHandler(next, "http-request",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}),
	)
}

// Route tags a handler with the route template it serves, so spans and
// metrics carry an http.route attribute.
//
// Without it every request collapses into one unlabelled series:
// otelhttp only knows the concrete URL path, which is useless as a metric
// label the moment a path contains an id. Tag the template, never the
// path, or cardinality follows traffic.
func Route(pattern string, h http.Handler) http.Handler {
	return otelhttp.WithRouteTag(pattern, h)
}
