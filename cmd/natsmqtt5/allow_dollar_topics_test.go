package main

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAllowDollarTopicsFlagAndVariable(t *testing.T) {
	cfg, err := parseConfig([]string{"-no-subject-prefix", "-allow-dollar-topics", "$app, $data"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, []string{"$app", "$data"}, cfg.broker.AllowDollarTopics)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_NO_SUBJECT_PREFIX": "true", "NATSMQTT5_ALLOW_DOLLAR_TOPICS": "$app"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, []string{"$app"}, cfg.broker.AllowDollarTopics)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Empty(t, cfg.broker.AllowDollarTopics)
}
