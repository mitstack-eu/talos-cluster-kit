package tmpl_test

import (
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/stretchr/testify/assert"
)

func TestWithoutCommentLines_LeavesOutEachLineButTheFirstThatHoldsOnlyAComment(t *testing.T) {
	script := "#!/usr/bin/env bash\n# Builds the image.\nset -euo pipefail\n\n  # an indented comment\n\t# a tabbed comment\n" +
		"echo '# a quoted hash'\nrun # a trailing comment\n"

	got := tmpl.WithoutCommentLines(script)

	assert.Equal(t, "#!/usr/bin/env bash\nset -euo pipefail\n\necho '# a quoted hash'\nrun # a trailing comment\n", got,
		"WithoutCommentLines(%q)", script)
}
