package eventflow

// WithID returns e with its EventID set from the workflow run that produces it.
func (e EventInput) WithID(workflowID string) EventInput {
	e.EventID = EventID(workflowID, e.EventType)
	return e
}
