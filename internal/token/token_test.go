package token

import "testing"

func TestTokenRoundTripAndSignature(t *testing.T) {
	service := NewTokenService("test-secret")
	value, err := service.GenerateWSToken(&TokenData{UserID: "u", UserName: "user"})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := service.VerifyWSToken(value)
	if err != nil {
		t.Fatal(err)
	}
	if payload.UserID != "u" || payload.UserName != "user" || payload.JTI == "" {
		t.Fatalf("unexpected identity: %+v", payload)
	}
	if _, err := NewTokenService("other-secret").VerifyWSToken(value); err == nil {
		t.Fatal("incorrect signature accepted")
	}
}

func TestGenerateRejectsMissingIdentity(t *testing.T) {
	for _, data := range []*TokenData{nil, {}} {
		if _, err := NewTokenService("secret").GenerateWSToken(data); err == nil {
			t.Fatal("missing identity accepted")
		}
	}
}
