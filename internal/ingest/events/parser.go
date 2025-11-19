package events

import "encoding/json"

func ParseTelemetryJSON(raw json.RawMessage) (*TelemetryEvent, error) {
	var evt TelemetryEvent
	if err := json.Unmarshal(raw, &evt); err != nil {
		return nil, err
	}

	evt.Raw = raw
	if err := evt.Validate(); err != nil {
		return nil, err
	}

	return &evt, nil
}
