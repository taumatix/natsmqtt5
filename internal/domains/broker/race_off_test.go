//go:build !race

package broker

// raceEnabled is true under -race, which makes CPU-time bounds meaningless (about ten times slower).
const raceEnabled = false
