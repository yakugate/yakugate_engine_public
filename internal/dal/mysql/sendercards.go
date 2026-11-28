package mysql

import (
	"context"
	"database/sql"
	"strings"

	"github.com/yakugate/yakugate/internal/dal"
)

// Selling cards per short code (config/0194, Saleem 19 Nov 2026): an
// account's short code may have an MT and an MO card (sender_rate_cards),
// and a rule's short code a card of the rule's direction
// (route_sender_rate_cards). provision writes them; the reference cache, the
// billing terms and the rater read them.

var (
	stSenderCards   = ConfigStmts.Add("config.accounts.sender_cards", "SELECT sender, COALESCE(mt_rate_card_id,0), COALESCE(mo_rate_card_id,0), COALESCE(updated_by,'') FROM sender_rate_cards WHERE account_id = ? ORDER BY sender", false)
	stSenderCardPut = ConfigStmts.Add("config.accounts.sender_card_put", `INSERT INTO sender_rate_cards (account_id, sender, mt_rate_card_id, mo_rate_card_id, updated_by) VALUES (?, ?, ?, ?, ?)
			ON DUPLICATE KEY UPDATE mt_rate_card_id = VALUES(mt_rate_card_id), mo_rate_card_id = VALUES(mo_rate_card_id), updated_by = VALUES(updated_by)`, false)
	stSenderCardsDelete       = ConfigStmts.Add("config.accounts.sender_cards_delete", "DELETE FROM sender_rate_cards WHERE account_id = ? AND sender IN (?)", false)
	stAccountRouteCardsDelete = ConfigStmts.Add("config.accounts.route_sender_cards_delete", `DELETE FROM route_sender_rate_cards
		 WHERE sender IN (?) AND route_id IN (SELECT id FROM routes WHERE account_id = ?)`, false)

	stRouteSenderCards   = ConfigStmts.Add("config.routing.sender_cards", "SELECT sender, rate_card_id, COALESCE(updated_by,'') FROM route_sender_rate_cards WHERE route_id = ? ORDER BY sender", false)
	stRouteSenderCardPut = ConfigStmts.Add("config.routing.sender_card_put", `INSERT INTO route_sender_rate_cards (route_id, sender, rate_card_id, updated_by) VALUES (?, ?, ?, ?)
			ON DUPLICATE KEY UPDATE rate_card_id = VALUES(rate_card_id), updated_by = VALUES(updated_by)`, false)
	stRouteSenderCardsDelete    = ConfigStmts.Add("config.routing.sender_cards_delete", "DELETE FROM route_sender_rate_cards WHERE route_id = ? AND sender IN (?)", false)
	stRouteSenderCardsDeleteAll = ConfigStmts.Add("config.routing.sender_cards_delete_all", "DELETE FROM route_sender_rate_cards WHERE route_id = ?", false)

	stVendorSenderCards   = ConfigStmts.Add("config.vendors.sender_cards", "SELECT sender, COALESCE(mt_rate_card_id,0), COALESCE(mo_rate_card_id,0), COALESCE(updated_by,'') FROM vendor_sender_rate_cards WHERE vendor_id = ? ORDER BY sender", false)
	stVendorSenderCardPut = ConfigStmts.Add("config.vendors.sender_card_put", `INSERT INTO vendor_sender_rate_cards (vendor_id, sender, mt_rate_card_id, mo_rate_card_id, updated_by) VALUES (?, ?, ?, ?, ?)
			ON DUPLICATE KEY UPDATE mt_rate_card_id = VALUES(mt_rate_card_id), mo_rate_card_id = VALUES(mo_rate_card_id), updated_by = VALUES(updated_by)`, false)
	stVendorSenderCardsDelete = ConfigStmts.Add("config.vendors.sender_cards_delete", "DELETE FROM vendor_sender_rate_cards WHERE vendor_id = ? AND sender IN (?)", false)

	stRefVendorSenderCards = ConfigStmts.Add("reference.vendor_sender_cards", `SELECT vendor_id, sender, COALESCE(mt_rate_card_id,0), COALESCE(mo_rate_card_id,0)
		  FROM vendor_sender_rate_cards WHERE mt_rate_card_id IS NOT NULL OR mo_rate_card_id IS NOT NULL`, false)
	stBillVendorSenderCards = BillingStmts.Add("billing.vendor_sender_cards", `SELECT vendor_id, sender, COALESCE(mt_rate_card_id,0), COALESCE(mo_rate_card_id,0)
		  FROM vendor_sender_rate_cards WHERE mt_rate_card_id IS NOT NULL OR mo_rate_card_id IS NOT NULL`, false)
	stBillVendorSenderMark = BillingStmts.Add("billing.vendor_sender_mark",
		`SELECT COUNT(*), MAX(updated_at) FROM vendor_sender_rate_cards`, false)

	stRefSenderCards = ConfigStmts.Add("reference.sender_cards", `SELECT account_id, sender, COALESCE(mt_rate_card_id,0), COALESCE(mo_rate_card_id,0)
		  FROM sender_rate_cards WHERE mt_rate_card_id IS NOT NULL OR mo_rate_card_id IS NOT NULL`, false)
	stRefRouteSenderCards = ConfigStmts.Add("reference.route_sender_cards",
		`SELECT route_id, sender, rate_card_id FROM route_sender_rate_cards WHERE rate_card_id > 0`, false)

	stBillSenderCards = BillingStmts.Add("billing.sender_cards", `SELECT account_id, sender, COALESCE(mt_rate_card_id,0), COALESCE(mo_rate_card_id,0)
		  FROM sender_rate_cards WHERE mt_rate_card_id IS NOT NULL OR mo_rate_card_id IS NOT NULL`, false)
	stBillRouteSenderCards = BillingStmts.Add("billing.route_sender_cards",
		`SELECT route_id, sender, rate_card_id FROM route_sender_rate_cards WHERE rate_card_id > 0`, false)
	stBillRouteSenderMark = BillingStmts.Add("billing.route_sender_mark",
		`SELECT COUNT(*), MAX(updated_at) FROM route_sender_rate_cards`, false)
)

// ---- an account's short codes ----

func (c configQ) SenderCardRows(ctx context.Context, accountID int64) ([]dal.SenderCardRow, error) {
	rows, err := c.q.QueryContext(ctx, stSenderCards.SQL, accountID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.SenderCardRow
	for rows.Next() {
		var r dal.SenderCardRow
		if err := rows.Scan(&r.Sender, &r.MT, &r.MO, &r.UpdatedBy); err != nil {
			return nil, dal.RowsError{Err: err}
		}
		out = append(out, r)
	}
	return out, accountRowsErr(rows)
}

func (c configQ) PutSenderCards(ctx context.Context, accountID int64, sender string, mt, mo int64, by string) error {
	_, err := c.q.ExecContext(ctx, stSenderCardPut.SQL, accountID, sender, nullID(mt), nullID(mo), nullStr(by))
	return err
}

// inMarks is "?,?,…" for n values.
func inMarks(n int) string { return strings.TrimSuffix(strings.Repeat("?,", n), ",") }

func (c configQ) DeleteSenderCards(ctx context.Context, accountID int64, senders []string) (int64, error) {
	if len(senders) == 0 {
		return 0, nil
	}
	_ = stSenderCardsDelete
	args := []any{accountID}
	for _, v := range senders {
		args = append(args, v)
	}
	res, err := c.q.ExecContext(ctx, "DELETE FROM sender_rate_cards WHERE account_id = ? AND sender IN ("+inMarks(len(senders))+")", args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (c configQ) DeleteAccountRouteSenderCards(ctx context.Context, accountID int64, senders []string) (int64, error) {
	if len(senders) == 0 {
		return 0, nil
	}
	_ = stAccountRouteCardsDelete
	args := make([]any, 0, len(senders)+1)
	for _, v := range senders {
		args = append(args, v)
	}
	args = append(args, accountID)
	res, err := c.q.ExecContext(ctx, "DELETE FROM route_sender_rate_cards WHERE sender IN ("+inMarks(len(senders))+
		") AND route_id IN (SELECT id FROM routes WHERE account_id = ?)", args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ---- a vendor's short codes (buying) ----

func (c configQ) VendorSenderCardRows(ctx context.Context, vendorID int64) ([]dal.SenderCardRow, error) {
	rows, err := c.q.QueryContext(ctx, stVendorSenderCards.SQL, vendorID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.SenderCardRow
	for rows.Next() {
		var r dal.SenderCardRow
		if err := rows.Scan(&r.Sender, &r.MT, &r.MO, &r.UpdatedBy); err != nil {
			return nil, dal.RowsError{Err: err}
		}
		out = append(out, r)
	}
	return out, accountRowsErr(rows)
}

func (c configQ) PutVendorSenderCards(ctx context.Context, vendorID int64, sender string, mt, mo int64, by string) error {
	_, err := c.q.ExecContext(ctx, stVendorSenderCardPut.SQL, vendorID, sender, nullID(mt), nullID(mo), nullStr(by))
	return err
}

func (c configQ) DeleteVendorSenderCards(ctx context.Context, vendorID int64, senders []string) (int64, error) {
	if len(senders) == 0 {
		return 0, nil
	}
	_ = stVendorSenderCardsDelete
	args := []any{vendorID}
	for _, v := range senders {
		args = append(args, v)
	}
	res, err := c.q.ExecContext(ctx, "DELETE FROM vendor_sender_rate_cards WHERE vendor_id = ? AND sender IN ("+inMarks(len(senders))+")", args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ---- a rule's short codes ----

func (c configQ) RouteSenderCardRows(ctx context.Context, ruleID int64) ([]dal.RouteSenderCardRow, error) {
	rows, err := c.q.QueryContext(ctx, stRouteSenderCards.SQL, ruleID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.RouteSenderCardRow
	for rows.Next() {
		var r dal.RouteSenderCardRow
		if err := rows.Scan(&r.Sender, &r.Card, &r.UpdatedBy); err != nil {
			return nil, dal.RowsError{Err: err}
		}
		out = append(out, r)
	}
	return out, accountRowsErr(rows)
}

func (c configQ) PutRouteSenderCard(ctx context.Context, ruleID int64, sender string, cardID int64, by string) error {
	_, err := c.q.ExecContext(ctx, stRouteSenderCardPut.SQL, ruleID, sender, cardID, nullStr(by))
	return err
}

func (c configQ) DeleteRouteSenderCards(ctx context.Context, ruleID int64, senders []string) (int64, error) {
	var res sql.Result
	var err error
	if senders == nil {
		res, err = c.q.ExecContext(ctx, stRouteSenderCardsDeleteAll.SQL, ruleID)
	} else {
		if len(senders) == 0 {
			return 0, nil
		}
		_ = stRouteSenderCardsDelete
		args := []any{ruleID}
		for _, v := range senders {
			args = append(args, v)
		}
		res, err = c.q.ExecContext(ctx, "DELETE FROM route_sender_rate_cards WHERE route_id = ? AND sender IN ("+inMarks(len(senders))+")", args...)
	}
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ---- the reference cache ----

func (r *ReferenceData) SenderRateCards(ctx context.Context) ([]dal.SenderCardRef, error) {
	rows, err := r.cfgRead(ctx).QueryContext(ctx, stRefSenderCards.SQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.SenderCardRef
	for rows.Next() {
		var x dal.SenderCardRef
		if err := rows.Scan(&x.AccountID, &x.Sender, &x.MT, &x.MO); err != nil {
			return nil, dal.RowsError{Err: err}
		}
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		return out, dal.RowsError{Err: err}
	}
	return out, nil
}

func (r *ReferenceData) RouteSenderRateCards(ctx context.Context) ([]dal.RouteSenderCardRef, error) {
	rows, err := r.cfgRead(ctx).QueryContext(ctx, stRefRouteSenderCards.SQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.RouteSenderCardRef
	for rows.Next() {
		var x dal.RouteSenderCardRef
		if err := rows.Scan(&x.RouteID, &x.Sender, &x.Card); err != nil {
			return nil, dal.RowsError{Err: err}
		}
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		return out, dal.RowsError{Err: err}
	}
	return out, nil
}

func (r *ReferenceData) VendorSenderRateCards(ctx context.Context) ([]dal.SenderCardRef, error) {
	rows, err := r.cfgRead(ctx).QueryContext(ctx, stRefVendorSenderCards.SQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.SenderCardRef
	for rows.Next() {
		var x dal.SenderCardRef
		if err := rows.Scan(&x.AccountID, &x.Sender, &x.MT, &x.MO); err != nil {
			return nil, dal.RowsError{Err: err}
		}
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		return out, dal.RowsError{Err: err}
	}
	return out, nil
}

// ---- billing ----

// SenderRateCards is each account's cards per short code (config/0194).
func (s *BillingStore) SenderRateCards(ctx context.Context) (map[int64]map[string][2]int64, error) {
	rows, err := s.db.QueryContext(ctx, stBillSenderCards.SQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]map[string][2]int64{}
	for rows.Next() {
		var id, mt, mo int64
		var sender string
		if err := rows.Scan(&id, &sender, &mt, &mo); err != nil {
			return nil, err
		}
		if out[id] == nil {
			out[id] = map[string][2]int64{}
		}
		out[id][sender] = [2]int64{mt, mo}
	}
	return out, rows.Err()
}

// routeSenderCards is every rule's card per short code (config/0194), read
// apart: a store without the table has none.
func (s *BillingStore) routeSenderCards(ctx context.Context) map[int64]map[string]int64 {
	out := map[int64]map[string]int64{}
	rows, err := s.db.QueryContext(ctx, stBillRouteSenderCards.SQL)
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var id, card int64
		var sender string
		if rows.Scan(&id, &sender, &card) == nil {
			if out[id] == nil {
				out[id] = map[string]int64{}
			}
			out[id][sender] = card
		}
	}
	return out
}

// vendorSenderCards is every vendor's buying cards per short code
// (config/0194), read apart: a store without the table has none.
func (s *BillingStore) vendorSenderCards(ctx context.Context) map[int64]map[string][2]int64 {
	out := map[int64]map[string][2]int64{}
	rows, err := s.db.QueryContext(ctx, stBillVendorSenderCards.SQL)
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var id, mt, mo int64
		var sender string
		if rows.Scan(&id, &sender, &mt, &mo) == nil {
			if out[id] == nil {
				out[id] = map[string][2]int64{}
			}
			out[id][sender] = [2]int64{mt, mo}
		}
	}
	return out
}

// senderMark is one of RateMark's tables read apart (the cards per short
// code, config/0194): its count and last change; -1 and NULL on a store
// without it.
func (s *BillingStore) senderMark(ctx context.Context, q string) (int64, sql.NullString) {
	var n int64
	var last sql.NullString
	if err := s.db.QueryRowContext(ctx, q).Scan(&n, &last); err != nil {
		return -1, sql.NullString{}
	}
	return n, last
}
