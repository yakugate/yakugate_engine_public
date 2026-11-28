package console

import (
	"bufio"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// Search keys for past days (Gateway → 7; 25 Nov 2026, Saleem: "we need to
// add more search options in logs and summaries", "all fields being searched
// be indexed"). hot/0094 put new search keys on the day templates only: a
// day table made after it has them, the days made before do not (each key
// is minutes of disk work on a day of millions, on a store taking traffic).
// This screen lists those days and, once told yes, gives them the keys one
// table at a time, newest day first, saying of each whether it was done.
// For a quiet hour; searching an older day works without, only slower.

// openDayKeys opens the hot store's day keys; a test replaces it.
var openDayKeys = dal.OpenDayKeys

// dayKeysShown is how many tables are listed before "… and N more".
const dayKeysShown = 20

func (p *Process) dayKeysMenu(ctx context.Context, sc *bufio.Scanner) {
	if (p.cfg.HotBackend != config.BackendMySQL && p.cfg.HotBackend != config.BackendMSSQL) || p.cfg.HotDSN == "" {
		p.errf("  This needs the record database (MySQL or SQL Server, YAKU_HOT_DSN); this gateway has none set.\n")
		return
	}
	k, err := openDayKeys(p.cfg.HotBackend, p.cfg.HotDSN)
	if err != nil {
		p.errf("  %v\n", err)
		return
	}
	defer k.Close()

	p.printf("\n  Search keys for past days\n\n")
	p.printf("  The day tables made before the 25 Nov 2026 search keys (hot/0094) lack them.\n")
	p.printf("  Searching such a day by network, protocol, parts, encoding or code works, only slower.\n\n")
	lctx, cancel := context.WithTimeout(ctx, time.Minute)
	missing, err := k.Missing(lctx)
	cancel()
	if err != nil {
		p.errf("  Could not read the record database: %v\n", err)
		return
	}
	if len(missing) == 0 {
		p.okf("  Every day table has the search keys. Nothing to do.\n")
		return
	}
	keys := 0
	for _, t := range missing {
		keys += len(t.Keys)
	}
	p.printf("  %d day table(s) lack %d key(s), newest day first:\n\n", len(missing), keys)
	for i, t := range missing {
		if i == dayKeysShown {
			p.printf("   … and %d more\n", len(missing)-dayKeysShown)
			break
		}
		p.printf("   %-28s %s\n", t.Table, dayKeyNames(t.Keys))
	}
	online, why, err := k.Online(ctx)
	if err != nil {
		p.errf("\n  Could not ask the server how it adds a key: %v\n", err)
		return
	}
	p.printf("\n  Each table is read once from end to end: minutes on a day of millions.\n")
	if online {
		p.printf("  %s.\n", why)
	} else {
		p.warnf("  %s.\n", why)
	}
	p.printf("  A table busy for more than 10 s is passed over and said so; run this again later for it.\n")
	p.printf("  Best in a quiet hour.\n\n")
	if !p.confirmWord(sc, fmt.Sprintf("Add the keys to these %d table(s) now, one at a time? Type yes", len(missing))) {
		return
	}
	p.printf("\n")
	done, failed := 0, 0
	for _, t := range missing {
		if ctx.Err() != nil {
			p.warnf("  Stopped: %d table(s) not tried.\n", len(missing)-done-failed)
			break
		}
		began := time.Now()
		p.printf("  %-28s ", t.Table)
		if err := k.Add(ctx, t); err != nil {
			failed++
			p.errf("failed: %v\n", err)
			continue
		}
		done++
		p.okf("done in %s\n", time.Since(began).Round(time.Second))
	}
	p.printf("\n  %d done, %d failed.\n", done, failed)
	if failed > 0 {
		p.printf("  Run this again to try the ones that failed; the ones done are not asked again.\n")
	}
}

// dayKeyNames is a table's missing keys, comma-separated.
func dayKeyNames(keys []dal.DayKey) string {
	names := make([]string, len(keys))
	for i, k := range keys {
		names[i] = k.Name
	}
	return strings.Join(names, ", ")
}
