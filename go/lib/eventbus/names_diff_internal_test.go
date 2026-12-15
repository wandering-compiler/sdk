package eventbus

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"unicode"
)

// legacyValidateTopic is ValidateTopic as it was before the single pass:
// split on `.`, then every segment's runes. The differential tests hold the
// two to the same accept/reject set and the same error.
func legacyValidateTopic(topic string) error {
	if topic == "" {
		return fmt.Errorf("%w: empty", ErrInvalidTopic)
	}
	for _, tok := range strings.Split(topic, ".") {
		if tok == "" {
			return fmt.Errorf("%w: %q has an empty segment", ErrInvalidTopic, topic)
		}
		for _, r := range tok {
			if r == '*' || r == '>' || unicode.IsSpace(r) || unicode.IsControl(r) {
				return fmt.Errorf("%w: %q contains %q", ErrInvalidTopic, topic, r)
			}
		}
	}
	return nil
}

var topicCorpus = []string{
	"", ".", "..", "a", "a.b", "a.b.c", ".a", "a.", "a..b", "a.*", "a.>", "*", ">",
	"a b", "a\tb", "a\x00b", "a.\x7f", "w17.written", "user.created.v2", "a.b*.c",
	"é.ü", "a.\xff\xfe", "\xff.", ".\xff", "a. ", "a. .b", "*..", "..*",
	"a.b.", "a . b", "x>y.z", "\u0085",
}

func sameVerdict(a, b error) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	return a == nil || (a.Error() == b.Error() && errors.Is(a, ErrInvalidTopic) && errors.Is(b, ErrInvalidTopic))
}

func TestValidateTopic_MatchesTheSplittingRule(t *testing.T) {
	for _, topic := range topicCorpus {
		if got, want := ValidateTopic(topic), legacyValidateTopic(topic); !sameVerdict(got, want) {
			t.Errorf("ValidateTopic(%q) = %v, the splitting rule says %v", topic, got, want)
		}
	}
}

func FuzzValidateTopic_MatchesTheSplittingRule(f *testing.F) {
	for _, topic := range topicCorpus {
		f.Add(topic)
	}
	f.Fuzz(func(t *testing.T, topic string) {
		if got, want := ValidateTopic(topic), legacyValidateTopic(topic); !sameVerdict(got, want) {
			t.Fatalf("ValidateTopic(%q) = %v, the splitting rule says %v", topic, got, want)
		}
	})
}

func TestSubjectCache_IsBoundedAndRight(t *testing.T) {
	var c subjectCache
	for i := range 3 * maxCachedSubjects {
		topic := fmt.Sprintf("t.%d", i)
		if got, want := c.subject("ch", topic), natsSubject("ch", topic); got != want {
			t.Fatalf("subject = %q, want %q", got, want)
		}
	}
	if n := len(*c.m.Load()); n != maxCachedSubjects {
		t.Errorf("cache holds %d subjects, want the cap %d", n, maxCachedSubjects)
	}
	// A cached pair and an uncached one both still answer correctly.
	if got := c.subject("ch", "t.0"); got != "ch.t.0" {
		t.Errorf("cached subject = %q", got)
	}
	if got := c.subject("ch", "t.2999"); got != "ch.t.2999" {
		t.Errorf("uncached subject = %q", got)
	}
}
