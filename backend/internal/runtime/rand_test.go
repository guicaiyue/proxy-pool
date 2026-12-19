package runtime

import (
	mrand "math/rand/v2"
)

type randSource = mrand.Rand

func newMTRand(seed uint64) *randSource {
	return mrand.New(mrand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
}
