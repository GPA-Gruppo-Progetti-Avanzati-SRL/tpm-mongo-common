package geojson_test

import (
	"testing"

	"github.com/GPA-Gruppo-Progetti-Avanzati-SRL/tpm-mongo-common/geojson"
	"github.com/stretchr/testify/require"
)

func TestDatatypes(t *testing.T) {
	// MongoDB HQ-style example near Rome: [longitude, latitude].
	p := geojson.GeoPoint{
		Type:        "Point",
		Coordinates: []float64{12.2270, 41.7697},
	}

	t.Log(p)             // default Stringer -> comma separator
	t.Log(p.Format(",")) // explicit Italian-style comma
	t.Log(p.Format(".")) // dot separator

	// Southern / western hemisphere, to show the S / W letters.
	rio := geojson.GeoPoint{Type: "Point", Coordinates: []float64{-43.1729, -22.9068}}
	t.Log(rio.Format(","))

	// Rounding edge case: 0.999833° latitude ≈ 59′,99 — shows the carry stays correct.
	edge := geojson.GeoPoint{Type: "Point", Coordinates: []float64{0, 0.9999}}
	t.Log(edge.Format(","))

	p, err := geojson.ParseLatLon("41.76958241666355, 12.224395155178653")
	require.NoError(t, err)
	t.Log(p.Format(","))
}
