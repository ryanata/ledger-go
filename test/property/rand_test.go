package property_test

import (
	mrand "math/rand"
)

func newRng(seed int) *mrand.Rand {
	return mrand.New(mrand.NewSource(int64(seed) ^ 0x5deece66d))
}
