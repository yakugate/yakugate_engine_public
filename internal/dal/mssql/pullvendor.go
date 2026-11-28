package mssql

import (
	"context"

	"github.com/yakugate/yakugate/internal/dal"
)

// The pull vendors (Saleem, 23 Nov 2026; internal/dal/pullvendor.go) on SQL
// Server, made like internal/dal/mysql/pullvendor.go: the ones the
// pull-vendor role loads, and where each one's messages wait.

// pullVendorsHead is the pull vendors' list up to its deployment filter.
const pullVendorsHead = `SELECT ` + wholeTable + ` id, COALESCE(company_id,0), cid, COALESCE(name,''), COALESCE(protocol_config,'{}'),
		        COALESCE(deployments,''), COALESCE(dlr_config,'{}'),
		        COALESCE(down_after_sec,30), COALESCE(recheck_after_sec,60), COALESCE(own_intermediate_dlr,0)
		   FROM vendors
		  WHERE transport='pull' AND service_status='active' AND `

var (
	// Registered with the filter of one deployment, as the other lists.
	stPullVendors = addTraffic("vendors.pull", pullVendorsHead+deploymentFilterOne)
	// Every pull vendor, whatever its status or deployment: a message may
	// wait for a paused one. A column that is not JSON reads as none
	// (JSON_VALUE would fail on it).
	stPullStores = addTraffic("vendors.pull_stores", `SELECT `+wholeTable+` cid,
		COALESCE(CASE WHEN ISJSON(protocol_config) = 1 THEN JSON_VALUE(protocol_config, '$.pull_store') END, '')
		FROM vendors WHERE transport='pull'`)
)

var _ dal.PullVendorRows = (*trafficRoleParts)(nil)

// PullVendors reads the active pull vendors placed on dep.
func (c *trafficRoleParts) PullVendors(ctx context.Context, dep string, each func(dal.PullVendorRow, error)) error {
	depFilter, depArgs := deploymentFilter("deployments", dep)
	rows, err := c.db.QueryContext(ctx, positional(pullVendorsHead+depFilter), depArgs...)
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
func (c *trafficRoleParts) PullStores(ctx context.Context) (map[string]string, error) {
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
