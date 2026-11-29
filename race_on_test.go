//go:build race

package ravensight

// The race detector slows plain code about tenfold, so the scrub timing
// cases allow ten times their limit under it. A quadratic rule still takes
// minutes on them.
const raceSlowdown = 10
