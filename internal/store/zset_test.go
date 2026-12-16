package store

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// model is the obviously correct sorted set the skip list is checked against:
// a slice kept sorted by (score, name).
type model []Member

func (m model) sorted() model {
	out := slices.Clone(m)
	slices.SortFunc(out, func(a, b Member) int {
		switch {
		case a.Score < b.Score:
			return -1
		case a.Score > b.Score:
			return 1
		}
		return compareStrings(a.Name, b.Name)
	})
	return out
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (m *model) add(name string, score float64) {
	for i := range *m {
		if (*m)[i].Name == name {
			(*m)[i].Score = score
			return
		}
	}
	*m = append(*m, Member{name, score})
}

func (m *model) remove(name string) {
	*m = slices.DeleteFunc(*m, func(x Member) bool { return x.Name == name })
}

func TestZSetMatchesModel(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	z := NewZSet()
	var m model
	for step := range 4000 {
		name := fmt.Sprintf("m%d", rng.IntN(150))
		switch rng.IntN(3) {
		case 0, 1:
			score := float64(rng.IntN(40)) // few distinct scores: many ties
			z.Add(name, score)
			m.add(name, score)
		default:
			z.Remove(name)
			m.remove(name)
		}
		if step%50 == 0 {
			checkZSet(t, z, m.sorted())
		}
	}
	checkZSet(t, z, m.sorted())
}

func checkZSet(t *testing.T, z *ZSet, want model) {
	t.Helper()
	if z.Len() != len(want) {
		t.Fatalf("Len %d, want %d", z.Len(), len(want))
	}
	if len(want) == 0 {
		return
	}
	last := len(want) - 1
	if got := z.RangeByRank(0, last, false); !slices.Equal(got, want) {
		t.Fatalf("order differs:\n got %v\nwant %v", got, want)
	}
	rev := slices.Clone(want)
	slices.Reverse(rev)
	if got := z.RangeByRank(0, last, true); !slices.Equal(got, rev) {
		t.Fatalf("reverse order differs:\n got %v\nwant %v", got, rev)
	}
	for i, w := range want {
		if r, ok := z.Rank(w.Name, false); !ok || r != i {
			t.Fatalf("Rank(%s) = %d,%v want %d", w.Name, r, ok, i)
		}
		if r, ok := z.Rank(w.Name, true); !ok || r != last-i {
			t.Fatalf("reverse Rank(%s) = %d,%v want %d", w.Name, r, ok, last-i)
		}
		if s, _ := z.Score(w.Name); s != w.Score {
			t.Fatalf("Score(%s) = %v want %v", w.Name, s, w.Score)
		}
	}
	for _, r := range []ScoreRange{
		{Min: 5, Max: 20},
		{Min: 5, Max: 20, MinEx: true},
		{Min: 5, Max: 20, MaxEx: true},
		{Min: math.Inf(-1), Max: math.Inf(1)},
		{Min: 100, Max: 200},
		{Min: 20, Max: 5},
	} {
		var inRange model
		for _, w := range want {
			if r.aboveMin(w.Score) && r.belowMax(w.Score) {
				inRange = append(inRange, w)
			}
		}
		if got := z.Count(r); got != len(inRange) {
			t.Fatalf("Count(%+v) = %d want %d", r, got, len(inRange))
		}
		got := z.RangeByScore(r, false, 0, -1)
		if !slices.Equal(got, inRange) && !(len(got) == 0 && len(inRange) == 0) {
			t.Fatalf("RangeByScore(%+v) = %v want %v", r, got, inRange)
		}
		revWant := slices.Clone(inRange)
		slices.Reverse(revWant)
		got = z.RangeByScore(r, true, 0, -1)
		if !slices.Equal(got, revWant) && !(len(got) == 0 && len(revWant) == 0) {
			t.Fatalf("reverse RangeByScore(%+v) = %v want %v", r, got, revWant)
		}
	}
}

func TestZSetAddReportsChange(t *testing.T) {
	z := NewZSet()
	if added, changed := z.Add("a", 1); !added || !changed {
		t.Fatal("first add must be added and changed")
	}
	if added, changed := z.Add("a", 1); added || changed {
		t.Fatal("same score must change nothing")
	}
	if added, changed := z.Add("a", 2); added || !changed {
		t.Fatal("new score must be a change, not an add")
	}
	if s, _ := z.Score("a"); s != 2 {
		t.Fatalf("score %v", s)
	}
}

func TestRangeByScoreLimit(t *testing.T) {
	z := NewZSet()
	for i := range 10 {
		z.Add(fmt.Sprintf("m%d", i), float64(i))
	}
	r := ScoreRange{Min: 0, Max: 9}
	got := z.RangeByScore(r, false, 2, 3)
	if len(got) != 3 || got[0].Name != "m2" || got[2].Name != "m4" {
		t.Fatalf("offset/count: %v", got)
	}
	got = z.RangeByScore(r, true, 1, 2)
	if len(got) != 2 || got[0].Name != "m8" || got[1].Name != "m7" {
		t.Fatalf("reverse offset/count: %v", got)
	}
	if got := z.RangeByScore(r, false, 0, 0); len(got) != 0 {
		t.Fatalf("count 0: %v", got)
	}
}

func BenchmarkZSetAdd(b *testing.B) {
	z := NewZSet()
	for i := range b.N {
		z.Add(fmt.Sprintf("m%d", i%100000), float64(i%977))
	}
}
