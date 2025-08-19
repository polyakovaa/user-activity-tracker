package models

type UserEvent struct {
	UserID string         `json:"user_id" validate:"required"`
	Type   string         `json:"type" validate:"required,oneof=click view search"`
	Data   map[string]any `json:"data"`
	Time   string         `json:"time" validate:"required"`
}
