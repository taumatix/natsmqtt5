package broker

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A shared subscription's messages come from its group's backlog, so a replay
// reads nothing for it: only the other filters are asked of the queue.
func TestUnsharedFiltersLeaveOutSharedSubscriptions(t *testing.T) {
	shared := &subscription{filter: "$share/g/a/b", share: "g"}
	plain := &subscription{filter: "a/b"}

	assert.Empty(t, unsharedFilters([]*subscription{shared}))
	assert.Equal(t, []string{"a/b"}, unsharedFilters([]*subscription{shared, plain}))
}
