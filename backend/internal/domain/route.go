package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	mrand "math/rand/v2"
	"strconv"
)

// StickyPick selects a node for (entryID, username) using rendezvous (HRW)
// hashing. Candidates must be the usable node keys; the selection is
// stateless, order independent, and removing a node moves only the keys that
// had it as top choice.
func StickyPick(entryID int64, username string, candidates []NodeKey) (NodeKey, bool) {
	if len(candidates) == 0 {
		return "", false
	}
	prefix := "sticky:v1\x00" + strconv.FormatInt(entryID, 10) + "\x00" + username + "\x00"
	var best NodeKey
	var bestScore [sha256.Size]byte
	have := false
	for _, k := range candidates {
		sum := sha256.Sum256([]byte(prefix + string(k)))
		if !have || bytes.Compare(sum[:], bestScore[:]) > 0 ||
			(bytes.Equal(sum[:], bestScore[:]) && k < best) {
			best = k
			bestScore = sum
			have = true
		}
	}
	return best, have
}

// StickyScore exposes the rendezvous score of a candidate (for diagnostics and
// tests).
func StickyScore(entryID int64, username string, key NodeKey) string {
	prefix := "sticky:v1\x00" + strconv.FormatInt(entryID, 10) + "\x00" + username + "\x00"
	sum := sha256.Sum256([]byte(prefix + string(key)))
	return hex.EncodeToString(sum[:])
}

// RotatePick selects the candidate at counter % len(candidates). Candidates
// must be sorted by node_key (as SelectCandidates returns them).
func RotatePick(counter uint64, candidates []NodeKey) (NodeKey, bool) {
	if len(candidates) == 0 {
		return "", false
	}
	return candidates[int(counter%uint64(len(candidates)))], true
}

// RandomPick selects uniformly at random. A nil r uses the global source.
func RandomPick(candidates []NodeKey, r *mrand.Rand) (NodeKey, bool) {
	if len(candidates) == 0 {
		return "", false
	}
	var i int
	if r != nil {
		i = r.IntN(len(candidates))
	} else {
		i = mrand.IntN(len(candidates))
	}
	return candidates[i], true
}

// LeastConnPick selects the candidate with the fewest active connections,
// breaking ties uniformly at random.
func LeastConnPick(candidates []NodeKey, active map[NodeKey]int, r *mrand.Rand) (NodeKey, bool) {
	if len(candidates) == 0 {
		return "", false
	}
	min := 0
	have := false
	tied := make([]NodeKey, 0, len(candidates))
	for _, k := range candidates {
		n := 0
		if active != nil {
			n = active[k]
		}
		if !have || n < min {
			min = n
			have = true
			tied = tied[:0]
			tied = append(tied, k)
		} else if n == min {
			tied = append(tied, k)
		}
	}
	return RandomPick(tied, r)
}

// PickByStrategy dispatches the random-mode strategies.
func PickByStrategy(strategy Strategy, candidates []NodeKey, active map[NodeKey]int, counter uint64, r *mrand.Rand) (NodeKey, bool) {
	switch strategy {
	case StrategyRotate:
		return RotatePick(counter, candidates)
	case StrategyLeastConn:
		return LeastConnPick(candidates, active, r)
	case StrategyRandom, "":
		return RandomPick(candidates, r)
	default:
		return "", false
	}
}
