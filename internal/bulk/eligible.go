package bulk

import (
	"fmt"
	"os"
)

// Allower is a deployments list (deployment.List): empty = everywhere.
type Allower interface {
	Allows(id string) bool
}

// MayPrepare says a gateway (here = its deployment owner, "" = an install
// with no deployments) may prepare a campaign of an account: the account is
// served here (its dry run routes as a submit here would).
func MayPrepare(here string, account Allower) bool {
	return here == "" || account == nil || account.Allows(here)
}

// MaySend says a gateway may send a campaign: the account is served here AND
// every vendor of its ready rows is placed here (a message goes on this
// gateway's own queues, and only a vendor placed here takes them). vendors
// holds the deployments of each vendor found in the rows; a vendor with no
// list known (nil) is placed everywhere.
func MaySend(here string, account Allower, vendors []Allower) bool {
	if !MayPrepare(here, account) {
		return false
	}
	if here == "" {
		return true
	}
	for _, v := range vendors {
		if v != nil && !v.Allows(here) {
			return false
		}
	}
	return true
}

// OwnerName is the name a process claims campaign jobs under: its
// deployment, host and process id (bulk_jobs.owner, at most 64 characters).
func OwnerName(deploymentID string) string {
	host, _ := os.Hostname()
	s := fmt.Sprintf("%s@%s:%d", deploymentID, host, os.Getpid())
	if len(s) > 64 {
		s = s[len(s)-64:]
	}
	return s
}
