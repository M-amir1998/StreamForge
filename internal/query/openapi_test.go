package query

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/M-amir1998/StreamForge/internal/schema"
)

// The OpenAPI document describes exactly the served endpoints, their
// parameters and the registry's metric names (a textual check: no YAML
// dependency).
func TestOpenAPIMatchesTheService(t *testing.T) {
	b, err := os.ReadFile("../../api/openapi/query.v1.yaml")
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	paths := regexp.MustCompile(`(?m)^  (/v1/[a-z/-]+):$`).FindAllStringSubmatch(doc, -1)
	if len(paths) != len(Parameters) {
		t.Fatalf("document has %d paths, service %d", len(paths), len(Parameters))
	}
	params := map[string]string{} // components/parameters name -> query name
	comp := doc[strings.Index(doc, "\n  parameters:\n"):strings.Index(doc, "\n  responses:\n")]
	for _, m := range regexp.MustCompile(`(?m)^    ([a-zA-Z]+):\n      name: ([a-z_]+)$`).FindAllStringSubmatch(comp, -1) {
		params[m[1]] = m[2]
	}
	for i, p := range paths {
		want, ok := Parameters[p[1]]
		if !ok {
			t.Fatalf("document path %s is not served", p[1])
		}
		var end int
		if i+1 < len(paths) {
			end = strings.Index(doc, paths[i+1][0])
		} else {
			end = strings.Index(doc, "\ncomponents:")
		}
		section := doc[strings.Index(doc, p[0]):end]
		var got []string
		for _, m := range regexp.MustCompile(`\$ref: "#/components/parameters/([a-zA-Z]+)"`).FindAllStringSubmatch(section, -1) {
			got = append(got, params[m[1]])
		}
		for _, m := range regexp.MustCompile(`(?m)^        - name: ([a-z_]+)$`).FindAllStringSubmatch(section, -1) {
			got = append(got, m[1])
		}
		slices.Sort(got)
		w := slices.Clone(want)
		slices.Sort(w)
		if !slices.Equal(got, w) {
			t.Fatalf("%s: document parameters %v, service %v", p[1], got, w)
		}
	}
	enum := regexp.MustCompile(`MetricName:\n      type: string\n      enum: \[([a-z_, ]+)\]`).FindStringSubmatch(doc)
	if enum == nil || enum[1] != strings.Join(schema.Builtin().MetricNames(), ", ") {
		t.Fatalf("metric enum %v, registry %v", enum, schema.Builtin().MetricNames())
	}
}
