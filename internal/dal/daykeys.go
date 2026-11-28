package dal

import (
	"context"
	"fmt"
	"regexp"
	"sort"

	"github.com/yakugate/yakugate/internal/platform/config"
)

// Search keys for past days (25 Nov 2026, Saleem: "we need to add more
// search options in logs and summaries", "all fields being searched be
// indexed"). hot/0094 gives the day templates (tpl_day_*) new search keys, so
// every day table made after it has them. The days made before are not
// altered by the migration (minutes of disk each on a store taking traffic);
// the console's "Search keys for past days" lists them and adds the keys by
// hand, one table at a time, in a quiet hour.
//
// What is database-neutral is here: which keys, on which kind of day table,
// and which tables lack which (MissingDayKeys, tested without a database).
// Each SQL DAL reads its catalog and runs the ALTER / CREATE INDEX.

// DayKeyFamily is one kind of day table, its template, and the search keys
// of hot/0094 it should have.
type DayKeyFamily struct {
	Kind     string // mt | mo | rejects | sub | dlr: <kind>_<company>_<YYYYMMDD>
	Template string
	Keys     []string
}

// DaySearchKeys are the keys hot/0094 put on the templates.
var DaySearchKeys = []DayKeyFamily{
	{Kind: "mt", Template: "tpl_day_mt", Keys: []string{"idx_net_at", "idx_proto_at", "idx_parts_at", "idx_enc_at"}},
	{Kind: "mo", Template: "tpl_day_mo", Keys: []string{"idx_err_at", "idx_net_at", "idx_proto_at", "idx_parts_at", "idx_enc_at"}},
	{Kind: "rejects", Template: "tpl_day_rejects", Keys: []string{"idx_net_at", "idx_proto_at", "idx_parts_at"}},
	{Kind: "sub", Template: "tpl_day_sub", Keys: []string{"idx_code_msg"}},
	{Kind: "dlr", Template: "tpl_day_dlr", Keys: []string{"idx_err_msg"}},
}

// DaySearchKeyNames is every key name of DaySearchKeys, once, sorted.
func DaySearchKeyNames() []string {
	seen := map[string]bool{}
	var out []string
	for _, f := range DaySearchKeys {
		for _, k := range f.Keys {
			if !seen[k] {
				seen[k] = true
				out = append(out, k)
			}
		}
	}
	sort.Strings(out)
	return out
}

// DayKey is a key by name, with its columns in order.
type DayKey struct {
	Name    string
	Columns []string
}

// DayTableKeys is one day table and the keys it lacks.
type DayTableKeys struct {
	Table string
	Keys  []DayKey
}

// DayKeyListing is what a store's catalog says: the tables (any names; the
// templates and the day tables are picked out by name) and, by table, the
// columns of each key named in DaySearchKeyNames that it has.
type DayKeyListing struct {
	Tables []string
	Keys   map[string]map[string][]string // table → key → columns
}

// dayTableRe is a day table of a kind: <kind>_<company>_<YYYYMMDD>.
func dayTableRe(kind string) *regexp.Regexp {
	return regexp.MustCompile(`^` + regexp.QuoteMeta(kind) + `_[0-9]+_[0-9]{8}$`)
}

// MissingDayKeys lists the day tables of fams that lack a key their template
// has, newest day first (the one the screens read most), each with the keys
// it lacks in the family's order and the template's columns. A key the
// template does not have (its migration has not run) is asked of nobody. A
// key a table has under the same name is taken as there, whatever its
// columns.
func MissingDayKeys(fams []DayKeyFamily, l DayKeyListing) []DayTableKeys {
	type found struct {
		day   string
		table DayTableKeys
	}
	var out []found
	for _, f := range fams {
		tpl := l.Keys[f.Template]
		var want []DayKey
		for _, k := range f.Keys {
			if cols := tpl[k]; len(cols) > 0 {
				want = append(want, DayKey{Name: k, Columns: append([]string(nil), cols...)})
			}
		}
		if len(want) == 0 {
			continue
		}
		re := dayTableRe(f.Kind)
		for _, t := range l.Tables {
			if !re.MatchString(t) {
				continue
			}
			var lacks []DayKey
			for _, k := range want {
				if len(l.Keys[t][k.Name]) == 0 {
					lacks = append(lacks, k)
				}
			}
			if len(lacks) > 0 {
				out = append(out, found{day: t[len(t)-8:], table: DayTableKeys{Table: t, Keys: lacks}})
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].day != out[j].day {
			return out[i].day > out[j].day
		}
		return out[i].table.Table < out[j].table.Table
	})
	tables := make([]DayTableKeys, len(out))
	for i, f := range out {
		tables[i] = f.table
	}
	return tables
}

// DayKeys is the console's "Search keys for past days" on the hot store, on a
// handle of its own.
type DayKeys interface {
	// Missing lists the day tables that lack a search key of hot/0094
	// (MissingDayKeys on the store's catalog).
	Missing(ctx context.Context) ([]DayTableKeys, error)
	// Online says whether a key is added with writes going on (true), or
	// with the table locked for writes while it runs; why says which.
	Online(ctx context.Context) (online bool, why string, err error)
	// Add adds t's keys to t.Table, waiting at most 10 s for a lock; a key
	// there already is passed over.
	Add(ctx context.Context, t DayTableKeys) error
	Close() error
}

// OpenDayKeys opens the hot store at dsn, of the kind named, for DayKeys.
func OpenDayKeys(kind config.Backend, dsn string) (DayKeys, error) {
	d, ok := Lookup(kind)
	if !ok {
		return nil, fmt.Errorf("dal: no %s DAL in this binary (have %v)", kind, Registered())
	}
	if d.DayKeys == nil {
		return nil, fmt.Errorf("dal: search keys for past days on %s: %w", kind, ErrNotServed)
	}
	return d.DayKeys(dsn)
}
