package geojson

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

type GeoPoint struct {
	Type        string    `json:"type,omitempty" bson:"type,omitempty"`               // always "Point"
	Coordinates []float64 `json:"coordinates,omitempty" bson:"coordinates,omitempty"` // [longitude, latitude]
	AsLatLong   string    `json:"as_lat_long,omitempty" bson:"-"`
}

func (s GeoPoint) IsZero() bool {
	return s.Type == "" && s.AsLatLong == "" && len(s.Coordinates) == 0
}

// String renders the point with a comma as the decimal separator,
// e.g. "41°46′,18 N · 12°13′,62 E". It is the default, locale-agnostic
// Stringer so GeoPoint prints sensibly with %v / fmt.Println.
func (p GeoPoint) String() string {
	return p.Format(",")
}

// Format renders the point as "DD°MM′<sep>ff H · DD°MM′<sep>ff H"
// (latitude first, then longitude), using degrees and decimal minutes
// with two fractional digits. decimalSep is the string placed between the
// whole minutes and the two fractional digits — "," for 46′,18, "." for 46′.18.
func (p GeoPoint) Format(decimalSep string) string {
	// Guard against a malformed/empty point rather than panicking on the index.
	if len(p.Coordinates) < 2 {
		return ""
	}
	lon, lat := p.Coordinates[0], p.Coordinates[1]
	// Latitude printed first to match the desired output, though it is
	// stored second in the GeoJSON coordinate array.
	return fmt.Sprintf("%s · %s",
		formatDMM(lat, "N", "S", decimalSep),
		formatDMM(lon, "E", "W", decimalSep),
	)
}

// formatDMM formats one signed decimal-degree value as `DD°MM′<sep>ff H`.
// pos is the hemisphere letter when v >= 0 (N or E), neg when v < 0 (S or W).
func formatDMM(v float64, pos, neg, decimalSep string) string {
	// Hemisphere comes from the sign; the printed numbers use the magnitude.
	hemi := pos
	if v < 0 {
		hemi = neg
	}

	// Work in hundredths of an arc-minute (centiminutes) as a single rounded
	// integer, so that every rounding carry is handled by plain integer math:
	//   - 1 degree          = 60 minutes      = 6000 centiminutes
	//   - 1 minute          = 100 centiminutes
	// This prevents impossible output like "60′" or ",100" when the two
	// fractional digits round up past a whole minute or a whole degree.
	centiMin := int(math.Round(math.Abs(v) * 60 * 100))

	deg := centiMin / 6000 // whole degrees
	rem := centiMin % 6000 // leftover centiminutes within the degree
	minInt := rem / 100    // whole minutes
	frac := rem % 100      // two-digit fraction of a minute

	// %02d zero-pads minutes and the fraction so 5.3′ prints as "05′<sep>30".
	return fmt.Sprintf("%d°%02d′%s%02d %s", deg, minInt, decimalSep, frac, hemi)
}

// MarshalJSON emits as_lat_long derived from coordinates every time, so the
// label is present for the frontend on both fresh parses and DB reads.
// The `alias` type strips GeoPoint's methods, avoiding infinite recursion.
func (p GeoPoint) MarshalJSON() ([]byte, error) {
	type alias GeoPoint
	a := alias(p)
	if len(p.Coordinates) >= 2 {
		a.AsLatLong = p.Format(",") // overwrite with the canonical label
	}
	return json.Marshal(a)
}

// Valid WGS84 coordinate bounds.
const (
	minLat, maxLat = -90.0, 90.0
	minLon, maxLon = -180.0, 180.0
)

// ParseLatLon parses the "lat, lon" decimal-degree text that Google Maps
// copies to the clipboard (e.g. "41.76970, 12.22700") into a GeoJSON point.
// NOTE the order flip: Google gives latitude first; GeoJSON stores [lon, lat].
// Out-of-range values are rejected here, rather than failing later at the
// MongoDB 2dsphere index with an opaque geo-key error.
func ParseLatLon(s string) (GeoPoint, error) {
	parts := strings.Split(s, ",")
	if len(parts) != 2 {
		return GeoPoint{}, fmt.Errorf("expected \"lat, lon\", got %q", s)
	}

	lat, err := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
	if err != nil {
		return GeoPoint{}, fmt.Errorf("bad latitude: %w", err)
	}
	if lat < minLat || lat > maxLat {
		return GeoPoint{}, fmt.Errorf("latitude %g out of range [%g, %g]", lat, minLat, maxLat)
	}

	lon, err := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
	if err != nil {
		return GeoPoint{}, fmt.Errorf("bad longitude: %w", err)
	}
	if lon < minLon || lon > maxLon {
		return GeoPoint{}, fmt.Errorf("longitude %g out of range [%g, %g]", lon, minLon, maxLon)
	}

	// Swap to GeoJSON order here.
	return GeoPoint{Type: "Point", Coordinates: []float64{lon, lat}}, nil
}
