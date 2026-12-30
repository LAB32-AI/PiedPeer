package api

import (
	"fmt"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/app"
)

// InviteMessage is the ready-to-send text around an invite token: what
// this is, who can read what, how to install and where to paste. The token
// is in it once. It is made only for the owner who asked for the invite,
// and is never logged.
func InviteMessage(token string, uses int, ttl time.Duration) string {
	who := "one person"
	if uses > 1 {
		who = fmt.Sprintf("%d people", uses)
	}
	return "I am inviting you to my private group on " + app.Name + ". Its members share AI models between their own computers.\n" +
		"Know this first: the member whose computer runs a model can read the prompts sent to it and the answers.\n\n" +
		"1. " + app.InstallStep + "\n" +
		"2. When it asks, choose \"I have an invitation\" and paste this:\n\n" +
		token + "\n\n" +
		"The invitation works for " + who + ", for " + inviteFor(ttl) + ". Keep it private: whoever has it can join the group.\n"
}

// inviteFor writes how long an invite works in plain words.
func inviteFor(ttl time.Duration) string {
	plural := func(n int, unit string) string {
		if n == 1 {
			return "1 " + unit
		}
		return fmt.Sprintf("%d %ss", n, unit)
	}
	switch {
	case ttl >= 48*time.Hour && ttl%(24*time.Hour) == 0:
		return plural(int(ttl/(24*time.Hour)), "day")
	case ttl >= time.Hour && ttl%time.Hour == 0:
		return plural(int(ttl/time.Hour), "hour")
	}
	return plural(max(1, int(ttl/time.Minute)), "minute")
}
