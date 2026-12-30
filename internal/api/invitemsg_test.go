package api

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/group"
)

// The invite endpoint gives the token and, around the same token, a text
// to send as it is. The text says who can read prompts, how to install
// (from the one constant) and where to paste; the token is in it once,
// and it uses none of the words this project does not use.
func TestInviteComesWithAMessageToSend(t *testing.T) {
	s, _, _ := startNode(t, nil)
	auth := map[string]string{"Authorization": "Bearer " + s.adminToken}
	if resp, body := do(t, s, "POST", "/admin/group/create", `{"name":"friends"}`, auth); resp.StatusCode != 200 {
		t.Fatal(body)
	}
	// What the page sends for its plain button: one use, 24 hours.
	resp, body := do(t, s, "POST", "/admin/group/invite", `{"ttl_seconds":86400,"uses":1}`, auth)
	if resp.StatusCode != 200 {
		t.Fatal(body)
	}
	var out struct {
		Token    string `json:"token"`
		InviteID string `json:"invite_id"`
		Message  string `json:"message"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatal(err)
	}
	if _, _, err := group.ParseInvite(out.Token); err != nil || out.InviteID == "" {
		t.Fatalf("token: %v", err)
	}
	for _, want := range []string{
		"the member whose computer runs a model can read the prompts sent to it and the answers",
		app.InstallStep,
		`choose "I have an invitation" and paste this:`,
		"\n\n" + out.Token + "\n\n",
		"works for one person, for 24 hours",
		"Keep it private",
	} {
		if !strings.Contains(out.Message, want) {
			t.Errorf("the message lacks %q:\n%s", want, strings.ReplaceAll(out.Message, out.Token, "<token>"))
		}
	}
	if n := strings.Count(out.Message, out.Token); n != 1 {
		t.Errorf("the token is in the message %d times", n)
	}
	if n := strings.Count(out.Message, "inv1."); n != 1 {
		t.Errorf("%d tokens in the message", n)
	}
	low := strings.ToLower(out.Message)
	for _, bad := range []string{"anonymous", "untraceable", "http://", "https://", "://"} {
		if strings.Contains(low, bad) {
			t.Errorf("the message holds %q", bad)
		}
	}
	// No download address exists yet, and the sentence names none.
	if strings.Contains(app.InstallStep, "/") || !strings.Contains(app.InstallStep, "ask me for the installer") {
		t.Errorf("install step: %q", app.InstallStep)
	}
}

func TestInviteMessageSaysForWhomAndHowLong(t *testing.T) {
	for _, c := range []struct {
		uses int
		ttl  time.Duration
		want string
	}{
		{1, time.Hour, "works for one person, for 1 hour."},
		{5, 7 * 24 * time.Hour, "works for 5 people, for 7 days."},
		{2, 24 * time.Hour, "works for 2 people, for 24 hours."},
		{1, 90 * time.Minute, "works for one person, for 90 minutes."},
		{1, 30 * time.Second, "works for one person, for 1 minute."},
	} {
		if m := InviteMessage("inv1.x", c.uses, c.ttl); !strings.Contains(m, c.want) {
			t.Errorf("%d uses, %s: %q", c.uses, c.ttl, m)
		}
	}
}
