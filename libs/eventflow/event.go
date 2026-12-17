package eventflow

// WithID returns e with its EventID set from the step of the workflow that
// produces it. The subject is e.Subject, or the aggregate when that is empty.
func (e EventInput) WithID(workflowID, step string) EventInput {
	subject := e.Subject
	if subject == "" {
		subject = e.AggregateID.String()
	}
	e.EventID = EventID(workflowID, step, e.EventType, subject)
	return e
}
