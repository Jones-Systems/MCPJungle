package model

// RegistrationLifecycle is never deleted: a fenced name cannot acquire another creation lifetime.
// Definition stores a versioned fingerprint of the server-normalized definition.
// Existing rows may still contain canonical JSON until they are fenced or retired.
type RegistrationLifecycle struct {
	Name           string `gorm:"primaryKey;not null"`
	Definition     string `gorm:"not null"`
	ServerID       uint
	State          string `gorm:"not null"`
	Fenced         bool   `gorm:"not null;default:false"`
	CleanupPending bool   `gorm:"not null;default:false"`
}
