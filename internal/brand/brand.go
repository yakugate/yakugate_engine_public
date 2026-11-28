// Package brand is the product's name, as the gateway shows it to people
// (customer scope NF-09, Saleem 18 Nov 2026: "everything changeable and
// configurable from envs, no fixed name"). With nothing set it reads as it
// always did: Yakugate.
//
//	YAKU_PRODUCT_NAME     the name ("Yakugate")
//	YAKU_PRODUCT_WEBSITE  the web address shown with it ("https://yakugate.com"; none = not shown)
//	YAKU_PRODUCT_CONTACT  the sales address in the console ("sales@yakugate.com"; none = not shown)
//	YAKU_PRODUCT_CREDIT   who made it, in the console ("Team YakuGate"; none = not shown)
//
// Logs, settings names, file names and the commands keep "yakugate": they
// are the program's, not what a customer reads.
package brand

import (
	"os"
	"strings"
)

// Default is the name when YAKU_PRODUCT_NAME is not set.
const Default = "Yakugate"

func setting(name, def string) string {
	v, ok := os.LookupEnv(name)
	v = strings.TrimSpace(v)
	switch {
	case !ok || v == "":
		return def
	case strings.EqualFold(v, "none"):
		return ""
	}
	return v
}

// Name is the product's name.
func Name() string {
	if n := setting("YAKU_PRODUCT_NAME", Default); n != "" {
		return n
	}
	return Default
}

// Custom says another name is set: the console then shows it in plain
// letters instead of the Yakugate logo, and leaves out what belongs to
// Yakugate unless it is set as well.
func Custom() bool { return Name() != Default }

// Website is the web address shown with the name ("" = none).
func Website() string { return setting("YAKU_PRODUCT_WEBSITE", defaultIf("https://yakugate.com")) }

// Contact is the sales address ("" = none).
func Contact() string { return setting("YAKU_PRODUCT_CONTACT", defaultIf("sales@yakugate.com")) }

// Credit is who made it ("" = none).
func Credit() string { return setting("YAKU_PRODUCT_CREDIT", defaultIf("Team YakuGate")) }

// defaultIf is Yakugate's own value under its own name, nothing under
// another: a renamed gateway does not show Yakugate's address by accident.
func defaultIf(v string) string {
	if Custom() {
		return ""
	}
	return v
}
