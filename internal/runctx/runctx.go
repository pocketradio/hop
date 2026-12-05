package runctx

import "context"

type key struct{}

const LegacyID = "legacy"

func WithID(ctx context.Context, id string) context.Context {
	if id == "" {
		id = LegacyID
	}
	return context.WithValue(ctx, key{}, id)
}

func ID(ctx context.Context) string {
	if id, ok := ctx.Value(key{}).(string); ok && id != "" {
		return id
	}
	return LegacyID
}
