// Copyright 2019 Prometheus Team
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package squadcast

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"

	commoncfg "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"

	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/notify"
	"github.com/prometheus/alertmanager/template"
	"github.com/prometheus/alertmanager/types"
)

const (
	// https://support.squadcast.com/integrations/incident-webhook-incident-webhook-api - 30KB.
	maxPayloadSize = 30000
)

// Notifier implements a Notifier for Squadcast notifications.
type Notifier struct {
	conf    *config.SquadcastConfig
	tmpl    *template.Template
	logger  *slog.Logger
	client  *http.Client
	retrier *notify.Retrier
	apiURL  string // for tests.
}

// New returns a new Squadcast notifier.
func New(c *config.SquadcastConfig, t *template.Template, l *slog.Logger, httpOpts ...commoncfg.HTTPClientOption) (*Notifier, error) {
	client, err := commoncfg.NewClientFromConfig(*c.HTTPConfig, "squadcast", httpOpts...)
	if err != nil {
		return nil, err
	}
	return &Notifier{
		conf:    c,
		tmpl:    t,
		logger:  l,
		client:  client,
		retrier: &notify.Retrier{},
		apiURL:  c.WebhookURL.String(),
	}, nil
}

// squadcastMessage represents the payload sent to Squadcast webhook API.
type squadcastMessage struct {
	Message     string         `json:"message"`
	Description string         `json:"description"`
	Tags        map[string]any `json:"tags"`
	Priority    string         `json:"priority"`
	Status      string         `json:"status"`
	EventID     string         `json:"event_id"`
	GroupLabels string         `json:"groupLabels"`
}

// Notify implements the Notifier interface.
func (n *Notifier) Notify(ctx context.Context, as ...*types.Alert) (bool, error) {
	key, err := notify.ExtractGroupKey(ctx)
	if err != nil {
		return false, err
	}

	logger := n.logger.With("group_key", key)
	logger.Debug("extracted group key")

	data := notify.GetTemplateData(ctx, n.tmpl, as, logger)
	tmpl := notify.TmplText(n.tmpl, data, &err)

	// Determine status based on alert state
	var status string
	alerts := types.Alerts(as...)
	switch alerts.Status() {
	case model.AlertResolved:
		status = "resolve"
	default:
		status = "trigger"
	}

	// Build tags from specified labels only
	tags := make(map[string]any)
	if len(n.conf.LabelsToTags) > 0 {
		// Only include labels specified in LabelsToTags
		for _, labelName := range n.conf.LabelsToTags {
			if value, ok := data.CommonLabels[labelName]; ok {
				tags[labelName] = value
			}
		}
	}

	// Convert GroupLabels to string
	groupLabelsStr := data.GroupLabels.String()

	// Create the message
	msg := &squadcastMessage{
		Message:     tmpl(n.conf.Message),
		Description: tmpl(n.conf.Description),
		Tags:        tags,
		Status:      status,
		EventID:     key.Hash(),
		GroupLabels: groupLabelsStr,
	}

	// Add priority if configured
	msg.Priority = tmpl(n.conf.Priority)

	if err != nil {
		return false, err
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(msg); err != nil {
		return false, fmt.Errorf("failed to encode Squadcast message: %w", err)
	}

	// Check if payload exceeds max size
	if buf.Len() > maxPayloadSize {
		return false, fmt.Errorf("payload size %d exceeds maximum allowed size %d", buf.Len(), maxPayloadSize)
	}

	logger.Debug("sending to squadcast", "message", buf.String())

	resp, err := notify.PostJSON(ctx, n.client, n.apiURL, &buf)
	if err != nil {
		return true, notify.RedactURL(err)
	}
	defer notify.Drain(resp)

	shouldRetry, err := n.retrier.Check(resp.StatusCode, resp.Body)
	if err != nil {
		return shouldRetry, notify.NewErrorWithReason(notify.GetFailureReasonFromStatusCode(resp.StatusCode), err)
	}

	return shouldRetry, nil
}
