package main

import (
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/multica-ai/multica/server/internal/analytics"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/realtime"
)

var javaPathParam = regexp.MustCompile(`\{([^}]+)\}`)

func canonicalJavaRoute(line string) string {
	return javaPathParam.ReplaceAllStringFunc(strings.TrimRight(line, "/"), func(part string) string {
		if strings.HasPrefix(part, "{*") {
			return "*"
		}
		return "{}"
	})
}

func routeDifferences(expected, actual []string) (missing, unexpected []string) {
	required := make(map[string]bool)
	registered := make(map[string]bool)
	for _, route := range expected {
		required[canonicalJavaRoute(route)] = true
	}
	for _, route := range actual {
		if route != "" && route != "POST /internal/dispatch" {
			registered[canonicalJavaRoute(route)] = true
		}
	}
	for route := range required {
		if !registered[route] {
			missing = append(missing, route)
		}
	}
	for route := range registered {
		if !required[route] {
			unexpected = append(unexpected, route)
		}
	}
	slices.Sort(missing)
	slices.Sort(unexpected)
	return missing, unexpected
}

// This compares registrations. The packaged-server tests separately check what
// reaches the application through Tomcat, including its TRACE and CONNECT policy.
func TestJavaBackendRouteInventory(t *testing.T) {
	file := os.Getenv("MULTICA_TEST_JAVA_ROUTES")
	if file == "" {
		t.Skip("requires the Spring route inventory")
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	router, _ := NewRouterWithOptions(testPool, realtime.NewHub(), events.New(), analytics.NoopClient{}, nil, RouterOptions{})
	var routes []string
	err = chi.Walk(router, func(method, path string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		routes = append(routes, method+" "+path)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	missing, unexpected := routeDifferences(routes, strings.Split(strings.TrimSpace(string(raw)), "\n"))
	if len(missing) != 0 || len(unexpected) != 0 {
		t.Fatalf("Java route inventory differs: missing %v, unexpected %v", missing, unexpected)
	}
	t.Logf("Matched %d Go method and path registrations", len(routes))
}

func TestJavaBackendRouteComparisonRetainsMethodsAndWildcardBoundaries(t *testing.T) {
	expected := []string{"GET /docs/{id}/", "POST /docs/{id}", "GET /media/*"}
	same := []string{"GET /docs/{key}", "POST /docs/{key}", "GET /media/{*path}", "POST /internal/dispatch"}
	if missing, unexpected := routeDifferences(expected, same); len(missing)+len(unexpected) != 0 {
		t.Fatalf("equivalent paths differ: %v %v", missing, unexpected)
	}
	different := []string{"GET /docs/{key}", "PUT /docs/{key}", "GET /media/{file}"}
	missing, unexpected := routeDifferences(expected, different)
	if !slices.Equal(missing, []string{"GET /media/*", "POST /docs/{}"}) ||
		!slices.Equal(unexpected, []string{"GET /media/{}", "PUT /docs/{}"}) {
		t.Fatalf("lost method or wildcard mismatch: %v %v", missing, unexpected)
	}
}
