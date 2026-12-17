package eventflow

// WithID returns e with its EventID set from the step of the workflow that
// produces it. The subject is the event's aggregate: the row it describes.
func (e EventInput) WithID(workflowID, step string) EventInput {
	e.EventID = EventID(workflowID, step, e.EventType, e.AggregateID.String())
	return e
}
