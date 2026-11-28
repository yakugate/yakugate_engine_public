// The settings of send tries and vendor quality.
package config

var _ = settings("Retry and quality", []setting{
	{"YAKU_MAX_ATTEMPTS", "Retired 16 Nov 2026: a message's tries are its routing rule's"},
	{"YAKU_QUALITY_WINDOW_MIN", "Minutes of results used to judge a vendor (default 60)"},
	{"YAKU_QUALITY_MIN_SAMPLE", "Results a vendor needs before it is judged (default 20)"},
})
