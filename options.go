package tracker

// WithPayload attaches arbitrary key-value data to the event.
func WithPayload(p map[string]interface{}) Option {
	return func(e *Event) {
		e.Payload = p
	}
}

// WithTags adds one or more string tags to the event.
func WithTags(tags ...string) Option {
	return func(e *Event) {
		e.Tags = append(e.Tags, tags...)
	}
}

// WithCategory sets the event category.
func WithCategory(cat string) Option {
	return func(e *Event) {
		e.Category = cat
	}
}

// WithContext merges additional context fields into the event.
func WithContext(ctx map[string]interface{}) Option {
	return func(e *Event) {
		if e.Context == nil {
			e.Context = make(Context)
		}
		for k, v := range ctx {
			e.Context[k] = v
		}
	}
}
