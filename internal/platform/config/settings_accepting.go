// The settings of accepting messages.
package config

var _ = settings("Accepting messages", []setting{
	{"YAKU_MAX_RECIPIENTS", "Most recipients in one submit request (default 500)"},
	{"YAKU_MAX_BATCH", "Most items in a personalised messages[] list (default 500)"},
	{"YAKU_MAX_SEGMENTS", "Most parts in one long message; longer is refused (default 10)"},
	{"YAKU_SENDER_MAX_ALPHA", "Longest letter sender ID (default 11)"},
	{"YAKU_SENDER_MAX_NUMERIC", "Longest number sender ID (default 15)"},
	{"YAKU_GLOBAL_TPS", "Gateway-wide limit, message parts per second; 0 = none"},
	{"YAKU_DEDUPE_TTL_SEC", "Seconds a message is remembered to catch duplicates (1800)"},
	{"YAKU_DEFAULT_TTL_SEC", "How long a message may wait to be sent, seconds (48 h)"},
	{"YAKU_SPRAY_DISTINCT_THRESHOLD", "Different logins one IP may try before it is blocked (3)"},
	{"YAKU_LOG_REJECTS", "off = do not record refused submits"},
	{"YAKU_REROUTE", "off = do not move messages off a vendor that is down"},
	{"YAKU_MASK_MIN_DIGITS", "Shortest digit run hidden when text is masked (default 4)"},
	// Bulk campaigns (19 Nov 2026): the roles bulk-prep and bulk-run.
	{"YAKU_BULK_MAX_FILE_ROWS", "Most rows in one file of a bulk campaign (1000000)"},
	{"YAKU_BULK_MAX_FILE_MB", "Largest file of a bulk campaign, in MB (100)"},
	{"YAKU_BULK_PREP_WORKERS", "Bulk campaigns one bulk-prep prepares at once (2)"},
	{"YAKU_BULK_PREP_BATCH", "Uploaded rows bulk-prep prepares in one step (1000)"},
	{"YAKU_BULK_PREP_PARALLEL", "Batches of one campaign bulk-prep judges at once, written in order (4)"},
	{"YAKU_BULK_RUN_BATCH", "Most campaign rows bulk-run reads at once (200)"},
	{"YAKU_BULK_RUN_PARTS", "Parts of a campaign batch bulk-run queues at once (4)"},
	{"YAKU_BULK_CLAIM_SEC", "Seconds a campaign job is held without a renewal (60)"},
	{"YAKU_BULK_LOST_SEC", "Seconds a campaign row stays sending before it is lost (600)"},
})
