package backup

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/platform/version"
)

// The files of one company's day on the backup server (customer scope NF-05,
// 18 Nov 2026): <base>/<company>/<YYYY-MM-DD>/
//
//	<table>.jsonl.gz   the rows, as a full backup writes them (dump, both)
//	<table>.sql        its CREATE TABLE (dump, both)
//	<table>.csv        the same rows, readable (csv, both)
//	MANIFEST.json      written LAST: every file's SHA-256, bytes, rows
//
// A folder without MANIFEST.json is a send that did not finish.

// The formats a day may be sent in (YAKU_FTP_BACKUP_FORMAT).
const (
	FormatDump = "dump"
	FormatCSV  = "csv"
	FormatBoth = "both"
)

// dayManifestFormat is bumped when the layout of a day changes in a way an
// older restore could not read.
const dayManifestFormat = 1

// DayTable is one table of a sent day.
type DayTable struct {
	Table string `json:"table"`
	Kind  string `json:"kind"`
	Rows  int64  `json:"rows"`
}

// DayManifest describes one company's day on the backup server.
type DayManifest struct {
	Format          int            `json:"format"`
	CompanyID       int64          `json:"company_id"`
	Day             string         `json:"day"` // YYYY-MM-DD, UTC
	BackupFormat    string         `json:"backup_format"`
	EncryptedBodies bool           `json:"encrypted_bodies"`
	MadeAt          time.Time      `json:"made_at"`
	GatewayVersion  string         `json:"gateway_version"`
	GatewayCommit   string         `json:"gateway_commit"`
	Tables          []DayTable     `json:"tables"`
	Files           []ManifestFile `json:"files"`
}

// HasDump says the day's rows can be restored from it (the dump files are
// there).
func (m *DayManifest) HasDump() bool {
	return m.BackupFormat == FormatDump || m.BackupFormat == FormatBoth
}

// File returns the entry for a file name, or nil.
func (m *DayManifest) File(name string) *ManifestFile {
	for i := range m.Files {
		if m.Files[i].Path == name {
			return &m.Files[i]
		}
	}
	return nil
}

// writeDayManifest hashes every file in dir (no folders below it) and writes
// MANIFEST.json, by temp file and rename. rows carries the rows of each data
// file by name.
func writeDayManifest(dir string, m DayManifest, rows map[string]int64) (*DayManifest, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	m.Format = dayManifestFormat
	m.GatewayVersion, m.GatewayCommit = version.Version, version.Commit
	m.Files = nil
	for _, e := range ents {
		if !e.Type().IsRegular() || e.Name() == ManifestName || strings.HasSuffix(e.Name(), ".tmp") {
			continue
		}
		sum, size, err := hashFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		f := ManifestFile{Path: e.Name(), SHA256: sum, Bytes: size}
		if n, ok := rows[e.Name()]; ok {
			n := n
			f.Rows = &n
		}
		m.Files = append(m.Files, f)
	}
	sort.Slice(m.Files, func(i, j int) bool { return m.Files[i].Path < m.Files[j].Path })
	body, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	tmp := filepath.Join(dir, ManifestName+".tmp")
	if err := os.WriteFile(tmp, append(body, '\n'), fileMode); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, filepath.Join(dir, ManifestName)); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	return &m, nil
}

// readDayManifest loads a day's manifest from a local file.
func readDayManifest(path string) (*DayManifest, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m DayManifest
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", ManifestName, err)
	}
	if m.Format > dayManifestFormat {
		return nil, fmt.Errorf("%s is format %d; this gateway reads up to %d", ManifestName, m.Format, dayManifestFormat)
	}
	return &m, nil
}

// checkFile says a local file is what the manifest says it is.
func checkFile(path string, want *ManifestFile) error {
	if want == nil {
		return errors.New("not in the manifest")
	}
	sum, size, err := hashFile(path)
	if err != nil {
		return err
	}
	if size != want.Bytes {
		return fmt.Errorf("%d bytes, the manifest says %d", size, want.Bytes)
	}
	if sum != want.SHA256 {
		return errors.New("its SHA-256 is not the manifest's")
	}
	return nil
}

// ddlColumns reads the column names, in table order, from a saved CREATE
// TABLE: MySQL's SHOW CREATE TABLE (`name` …) or the SQL Server DAL's
// ([name] …). Keys and constraints are not columns.
func ddlColumns(ddl string) []string {
	open := strings.Index(ddl, "(")
	if open < 0 {
		return nil
	}
	var cols []string
	for _, line := range strings.Split(ddl[open+1:], "\n") {
		l := strings.TrimSpace(line)
		if strings.HasPrefix(l, ")") {
			break
		}
		switch {
		case strings.HasPrefix(l, "`"):
			if end := strings.Index(l[1:], "`"); end >= 0 {
				cols = append(cols, l[1:1+end])
			}
		case strings.HasPrefix(l, "["):
			if end := strings.Index(l[1:], "]"); end >= 0 {
				cols = append(cols, l[1:1+end])
			}
		}
	}
	return cols
}

// renameDDL is a saved CREATE TABLE for another name: every mention of the
// table's name becomes the new one — the table, and on SQL Server the
// constraint names made from it (PK_mt_7_20260801 → PK_rst_mt_7_20260801,
// which SQL Server needs unique in the database). A day table's statement
// names no other table.
func renameDDL(ddl, from, to string) (string, error) {
	if !strings.Contains(ddl, from) {
		return "", fmt.Errorf("the saved CREATE TABLE does not name %s", from)
	}
	return strings.ReplaceAll(ddl, from, to), nil
}

// csvFromDump writes the rows of a dump file (gzipped JSON lines) as CSV:
// a header of the columns in table order (cols; a key no column names is
// added after them, in name order), one line a row, quoted as RFC 4180 says
// (CRLF line ends; a field with a comma, a quote, a CR or LF, or a space at
// either end in double quotes, its quotes doubled). The bytes of a value are
// kept as they are — a line break inside a body stays the one it is. A NULL
// is an empty field; a binary value is written "base64:<data>". Bodies are
// as the dump has them: sealed when the dump sealed them. It answers the
// rows written.
func csvFromDump(dumpPath, csvPath string, cols []string) (int64, error) {
	in, err := os.Open(dumpPath)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	gz, err := gzip.NewReader(in)
	if err != nil {
		return 0, err
	}
	defer gz.Close()
	dec := json.NewDecoder(bufio.NewReaderSize(gz, 1<<16))

	out, err := os.OpenFile(csvPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, fileMode)
	if err != nil {
		return 0, err
	}
	bw := bufio.NewWriterSize(out, 1<<16)
	w := &csvWriter{w: bw}
	var n int64
	header := append([]string(nil), cols...)
	wrote := false
	writeHeader := func(first map[string]any) error {
		have := map[string]bool{}
		for _, c := range header {
			have[c] = true
		}
		var extra []string
		for k := range first {
			if !have[k] {
				extra = append(extra, k)
			}
		}
		sort.Strings(extra)
		header = append(header, extra...)
		wrote = true
		return w.Write(header)
	}
	for {
		var row map[string]any
		if err := dec.Decode(&row); err == io.EOF {
			break
		} else if err != nil {
			out.Close()
			return n, fmt.Errorf("row %d: %w", n+1, err)
		}
		if !wrote {
			if err := writeHeader(row); err != nil {
				out.Close()
				return n, err
			}
		}
		rec := make([]string, len(header))
		for i, c := range header {
			rec[i] = csvValue(row[c])
		}
		if err := w.Write(rec); err != nil {
			out.Close()
			return n, err
		}
		n++
	}
	if !wrote {
		if err := writeHeader(nil); err != nil {
			out.Close()
			return n, err
		}
	}
	if err := bw.Flush(); err != nil {
		out.Close()
		return n, err
	}
	return n, out.Close()
}

// csvWriter writes RFC 4180 records without touching a field's bytes
// (encoding/csv turns a LF inside a field into CRLF when its line ends are
// CRLF, and drops a CR).
type csvWriter struct{ w *bufio.Writer }

func (c *csvWriter) Write(rec []string) error {
	for i, f := range rec {
		if i > 0 {
			c.w.WriteByte(',')
		}
		if f != "" && (strings.ContainsAny(f, ",\"\r\n") || f[0] == ' ' || f[len(f)-1] == ' ') {
			c.w.WriteByte('"')
			c.w.WriteString(strings.ReplaceAll(f, `"`, `""`))
			c.w.WriteByte('"')
		} else {
			c.w.WriteString(f)
		}
	}
	_, err := c.w.WriteString("\r\n")
	return err
}

// csvValue is one value of a dump row as a CSV field.
func csvValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case map[string]any:
		if b, ok := x["b64"].(string); ok && len(x) == 1 {
			return "base64:" + b
		}
	}
	b, _ := json.Marshal(v)
	return string(b)
}
