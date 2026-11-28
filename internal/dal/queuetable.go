package dal

import "strings"

// QueueTableName is a vendor's queue table: "queue_" and the cid in lower
// case, every character outside a-z, 0-9 and _ made "_". The one mapping
// (25 Nov 2026): the queue stores name the table this way, and the console's
// make / count / drop (VendorQueueTables) used the cid as typed — on MySQL,
// where table names are case-sensitive, a cid with capitals (production has
// pm_fuel_mobilink_MT_9771) got an empty table of its own, a count of 0 before
// a delete, and a drop of the wrong table. refdata.QueueDepthKey and
// monitor.QueueKey give the same name without the prefix (queuetable_test.go).
func QueueTableName(cid string) string {
	b := []byte(strings.ToLower(cid))
	for i, c := range b {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
			b[i] = '_'
		}
	}
	return "queue_" + string(b)
}
