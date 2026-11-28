package mysql

import (
	"context"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
)

// The pull vendors (Saleem, 23 Nov 2026; internal/dal/pullvendor.go): the
// ones the pull-vendor role loads, and where each one's messages wait. On
// the config store's pool, beside the other vendor lists (roleconfig.go).

var (
	stPullVendors = RoleStmts.Add("vendors.pull",
		`SELECT id, COALESCE(company_id,0), cid, COALESCE(name,''), COALESCE(protocol_config,'{}'),
		        COALESCE(deployments,''), COALESCE(dlr_config,'{}'),
		        COALESCE(down_after_sec,30), COALESCE(recheck_after_sec,60), COALESCE(own_intermediate_dlr,0)
		   FROM vendors
		  WHERE transport='pull' AND service_status='active'
		  -- Only the vendors placed on THIS deployment (config/0122), as
		  -- every vendor role; a vendor placed nowhere is loaded everywhere.
		    AND `, false)
	// Every pull vendor, whatever its status or deployment: a message may
	// wait for a paused one. A JSON null reads as the word null.
	stPullStores = RoleStmts.Add("vendors.pull_stores",
		`SELECT cid, COALESCE(JSON_UNQUOTE(JSON_EXTRACT(protocol_config,'$.pull_store')),'')
		   FROM vendors WHERE transport='pull'`, false)
)

var _ dal.PullVendorRows = (*roleParts)(nil)

// PullVendors reads the active pull vendors placed on dep.
func (c *roleParts) PullVendors(ctx context.Context, dep string, each func(dal.PullVendorRow, error)) error {
	depFilter, depArgs := deployment.SQLFilter("deployments", dep)
	// The registry trims the trailing space after AND: put it back.
	rows, err := c.db.QueryContext(ctx, stPullVendors.SQL+" "+depFilter, depArgs...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var v dal.PullVendorRow
		err := rows.Scan(&v.ID, &v.CompanyID, &v.CID, &v.Name, &v.ProtocolConfig, &v.Deployments, &v.DLRConfig,
			&v.DownAfterSec, &v.RecheckAfterSec, &v.OwnIntermediate)
		each(v, err)
	}
	// A list cut short is not a smaller set of vendors.
	return rows.Err()
}

// PullStores reads every pull vendor's pull_store by cid.
func (c *roleParts) PullStores(ctx context.Context) (map[string]string, error) {
	rows, err := c.db.QueryContext(ctx, stPullStores.SQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var cid, store string
		if err := rows.Scan(&cid, &store); err != nil {
			return nil, err
		}
		out[cid] = dal.CleanPullStore(store)
	}
	return out, rows.Err()
}
