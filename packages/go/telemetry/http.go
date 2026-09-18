package telemetry

import (
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
)

func Middleware(next http.Handler) http.Handler {
	return otelhttp.NewHandler(next, "http-request",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}),
	)
}

// Route tags a handler with the route template it serves, so metrics
// carry an http.route attribute. Spans get the route automatically;
// otelhttp.WithRouteTag, which used to do this for metrics too, was
// removed in v0.69.0 in favour of the request-scoped Labeler that
// Middleware's otelhttp.NewHandler already places in the context.
//
// Without it every request collapses into one unlabelled series:
// otelhttp only knows the concrete URL path, which is useless as a metric
// label the moment a path contains an id. Tag the template, never the
// path, or cardinality follows traffic.
func Route(pattern string, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if labeler, ok := otelhttp.LabelerFromContext(r.Context()); ok {
			labeler.Add(attribute.String("http.route", pattern))
		}
		h.ServeHTTP(w, r)
	})
}
