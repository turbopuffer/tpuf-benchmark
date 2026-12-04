package bench

import "math/rand/v2"

const rallyVectorNamespaceCount = 125

func rallyVectorNamespaceSizes(documents int) []int {
	sizes := make([]int, rallyVectorNamespaceCount)
	for range documents {
		sizes[rallyVectorPartition(rand.Float64(), rand.IntN)]++
	}
	return sizes
}

func rallyVectorPartition(tierSample float64, pickPartition func(int) int) int {
	const (
		smallCount   = 100
		mediumCount  = 20
		largeCount   = 5
		smallWeight  = smallCount * (1000 + 10000) / 2
		mediumWeight = mediumCount * (10000 + 100000) / 2
		largeWeight  = largeCount * (100000 + 1000000) / 2
	)
	tierWeight := tierSample * (smallWeight + mediumWeight + largeWeight)
	switch {
	case tierWeight < smallWeight:
		return pickPartition(smallCount)
	case tierWeight < smallWeight+mediumWeight:
		return smallCount + pickPartition(mediumCount)
	default:
		return smallCount + mediumCount + pickPartition(largeCount)
	}
}
