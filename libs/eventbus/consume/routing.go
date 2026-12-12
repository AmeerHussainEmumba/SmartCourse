package consume

import (
	"fmt"
	"slices"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
)

// TopicsFor returns the sorted, de-duplicated topics a handler's event types
// live on: what its consumer group subscribes to.
func TopicsFor(h delivery.Handler) ([]string, error) {
	var out []string
	for et := range h.EventTypes {
		t, err := eventbus.TopicFor(et)
		if err != nil {
			return nil, fmt.Errorf("handler %s: %w", h.ConsumerName, err)
		}
		if !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("handler %s registers no event types", h.ConsumerName)
	}
	slices.Sort(out)
	return out, nil
}
