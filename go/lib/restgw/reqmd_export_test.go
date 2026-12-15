package restgw

// RaceEnabled lets the package's external tests skip their allocation pins
// under the race detector, as the internal ones do (raceEnabled).
const RaceEnabled = raceEnabled
