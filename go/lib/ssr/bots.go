package ssr

import (
	"fmt"
	"strings"
)

// Class is what a User-Agent is to SSR.
type Class int

const (
	// Person: not a known bot. Gets the single-page app.
	Person Class = iota
	// Crawler: a search crawler. Always gets the full page.
	Crawler
	// Preview: a link-preview bot. Gets the head ([PreviewsHead]) or the
	// full page.
	Preview
)

func (c Class) String() string {
	switch c {
	case Crawler:
		return "crawler"
	case Preview:
		return "preview"
	}
	return "person"
}

// Bot is one User-Agent substring, matched without regard to case.
type Bot struct {
	Match string
	Class Class
}

// DefaultBots is the maintained list. Detection is not a security boundary:
// a client faking a crawler's User-Agent gets the same anonymous page a
// crawler gets.
//
// Each entry is a FETCHER's token, never an app's name: an app's in-app
// browser (Snapchat, Pinterest, Instagram, Facebook, LinkedIn, Viber, …)
// carries the app's name in a person's User-Agent, and a person must keep
// getting the app. So Pinterest is `Pinterestbot` (and `Pinterest/0.`, its
// older crawler), not `Pinterest`; Snapchat's preview is `Snap URL Preview
// Service`; Bluesky's is its card fetcher `Cardyb`; Viber is not listed (no
// fetcher token of its own is documented).
var DefaultBots = []Bot{
	// Search crawlers.
	{"Googlebot", Crawler},
	{"Google-InspectionTool", Crawler},
	{"Storebot-Google", Crawler},
	{"AdsBot-Google", Crawler},
	{"bingbot", Crawler},
	{"BingPreview", Crawler},
	{"Applebot", Crawler},
	{"DuckDuckBot", Crawler},
	{"YandexBot", Crawler},
	{"YandexMobileBot", Crawler},
	{"Baiduspider", Crawler},
	{"SeznamBot", Crawler},
	{"Sogou web spider", Crawler},
	{"Exabot", Crawler},
	{"PetalBot", Crawler},
	{"Qwantbot", Crawler},
	{"Yeti/", Crawler},
	{"ia_archiver", Crawler},
	// Link previews.
	{"facebookexternalhit", Preview},
	{"Facebot", Preview},
	{"meta-externalagent", Preview},
	{"Twitterbot", Preview},
	{"LinkedInBot", Preview},
	{"Slackbot", Preview},
	{"Slack-ImgProxy", Preview},
	{"Discordbot", Preview},
	{"WhatsApp", Preview},
	{"TelegramBot", Preview},
	{"Pinterestbot", Preview},
	{"Pinterest/0.", Preview},
	{"redditbot", Preview},
	{"Embedly", Preview},
	{"SkypeUriPreview", Preview},
	{"vkShare", Preview},
	{"Iframely", Preview},
	{"Mastodon", Preview},
	{"Cardyb", Preview},
	{"Snap URL Preview Service", Preview},
	{"Google-PageRenderer", Preview},
}

// Bots classifies User-Agents.
type Bots struct {
	list []Bot // Match lower-cased
}

// NewBots builds the list from a `bots:` override: nil, empty or
// ["default"] is [DefaultBots]; "default" in a longer list includes it;
// `preview:<substring>` adds a preview bot, another entry a search crawler.
func NewBots(override []string) (*Bots, error) {
	b := &Bots{}
	if len(override) == 0 {
		override = []string{"default"}
	}
	for _, e := range override {
		e = strings.TrimSpace(e)
		switch {
		case e == "":
			return nil, fmt.Errorf("bots: an empty entry")
		case strings.EqualFold(e, "default"):
			for _, d := range DefaultBots {
				b.list = append(b.list, Bot{strings.ToLower(d.Match), d.Class})
			}
		case strings.HasPrefix(strings.ToLower(e), "preview:"):
			m := strings.TrimSpace(e[len("preview:"):])
			if m == "" {
				return nil, fmt.Errorf("bots: %q names no User-Agent substring", e)
			}
			b.list = append(b.list, Bot{strings.ToLower(m), Preview})
		default:
			b.list = append(b.list, Bot{strings.ToLower(e), Crawler})
		}
	}
	return b, nil
}

// Classify returns the class of a User-Agent: the first entry it contains.
func (b *Bots) Classify(ua string) Class {
	if ua == "" {
		return Person
	}
	l := strings.ToLower(ua)
	for _, e := range b.list {
		if strings.Contains(l, e.Match) {
			return e.Class
		}
	}
	return Person
}

// Classify is [Bots.Classify] over [DefaultBots].
func Classify(ua string) Class { return defaultBots.Classify(ua) }

var defaultBots, _ = NewBots(nil)
