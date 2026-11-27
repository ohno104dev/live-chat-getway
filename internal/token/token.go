package token

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const wsTokenTTL = 30 * time.Second

type TokenService struct {
	secret []byte
}

type TokenData struct {
	UserID   string
	UserName string
}

type TokenPayload struct {
	UserID    string `json:"user_id"`
	UserName  string `json:"user_name"`
	JTI       string `json:"jti"`
	ExpiresAt uint64 `json:"expires_at"`
}

func NewTokenService(secret string) *TokenService {
	return &TokenService{
		secret: []byte(secret),
	}
}

func (s *TokenService) GenerateWSToken(data *TokenData) (string, error) {
	if data == nil || data.UserID == "" {
		return "", errors.New("token user_id is required")
	}
	payload := TokenPayload{
		UserID:    data.UserID,
		UserName:  data.UserName,
		JTI:       rand.Text(),
		ExpiresAt: uint64(time.Now().Add(wsTokenTTL).Unix()),
	}

	pb, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal token payload error: %w", err)
	}

	mac := hmac.New(sha256.New, s.secret)
	mac.Write(pb)
	signature := mac.Sum(nil)

	encodedPayload := base64.RawURLEncoding.EncodeToString(pb)
	encodedSignature := base64.RawURLEncoding.EncodeToString(signature)

	return encodedPayload + "." + encodedSignature, nil
}

func (s *TokenService) VerifyWSToken(token string) (*TokenPayload, error) {
	encodedPayload, encodedSignature, ok := strings.Cut(token, ".")
	if !ok {
		return nil, errors.New("invalid token format")
	}

	pb, err := base64.RawURLEncoding.DecodeString(encodedPayload)
	if err != nil {
		return nil, errors.New("invalid token payload encoding")
	}

	signature, err := base64.RawURLEncoding.DecodeString(encodedSignature)
	if err != nil {
		return nil, errors.New("invalid token signature encoding")
	}

	mac := hmac.New(sha256.New, s.secret)
	mac.Write(pb)

	if !hmac.Equal(signature, mac.Sum(nil)) {
		return nil, errors.New("invalid token signature")
	}

	var payload TokenPayload
	if err := json.Unmarshal(pb, &payload); err != nil {
		return nil, fmt.Errorf("invalid token payload: %w", err)
	}

	if uint64(time.Now().Unix()) >= payload.ExpiresAt {
		return nil, errors.New("token expired")
	}

	if payload.UserID == "" || payload.JTI == "" {
		return nil, errors.New("invalid token identity")
	}
	return &payload, nil
}
