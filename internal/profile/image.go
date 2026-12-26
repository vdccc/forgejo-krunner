package profile

import "regexp"

const imageComponent = `[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*`

var pinnedImage = regexp.MustCompile(`^(?:[A-Za-z0-9.-]+(?::[0-9]+)?/)?(?:` + imageComponent + `/)*` +
	imageComponent + `(?::[A-Za-z0-9_][A-Za-z0-9_.-]{0,127})?@sha256:[0-9a-f]{64}$`)

// ValidImageDigest accepts a named image with an optional tag and a mandatory SHA-256 pin.
func ValidImageDigest(image string) bool {
	return pinnedImage.MatchString(image)
}
