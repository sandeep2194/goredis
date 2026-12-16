package store

import "math/rand/v2"

const (
	maxLevel = 32
	// levelP is the chance that a node also appears one level higher. 1/4, as
	// in Redis, gives a shallower list than 1/2 for the same search cost.
	levelP = 4
)

// Member is one sorted-set element with its score.
type Member struct {
	Name  string
	Score float64
}

// ScoreRange is an interval of scores; MinEx and MaxEx make an end exclusive.
type ScoreRange struct {
	Min, Max     float64
	MinEx, MaxEx bool
}

func (r ScoreRange) aboveMin(s float64) bool {
	if r.MinEx {
		return s > r.Min
	}
	return s >= r.Min
}

func (r ScoreRange) belowMax(s float64) bool {
	if r.MaxEx {
		return s < r.Max
	}
	return s <= r.Max
}

type skipLevel struct {
	next *node
	span int // how many level-0 steps next is away: this is what makes rank queries O(log n)
}

type node struct {
	member string
	score  float64
	prev   *node
	levels []skipLevel
}

// ZSet is a sorted set: members ordered by score, then by name. A skip list
// with spans gives O(log n) insert, remove, rank and range start; a map gives
// O(1) score lookup by member.
type ZSet struct {
	head   *node // sentinel with maxLevel levels
	tail   *node
	length int
	level  int // levels in use
	scores map[string]float64
}

// NewZSet returns an empty sorted set.
func NewZSet() *ZSet {
	return &ZSet{
		head:   &node{levels: make([]skipLevel, maxLevel)},
		level:  1,
		scores: make(map[string]float64),
	}
}

// Len is the number of members.
func (z *ZSet) Len() int { return z.length }

// Score returns the score of member.
func (z *ZSet) Score(member string) (float64, bool) {
	s, ok := z.scores[member]
	return s, ok
}

// Add sets the score of member. added is true when the member is new;
// changed is true when it is new or its score differs.
func (z *ZSet) Add(member string, score float64) (added, changed bool) {
	old, exists := z.scores[member]
	if exists {
		if old == score {
			return false, false
		}
		z.remove(old, member)
	}
	z.insert(score, member)
	z.scores[member] = score
	return !exists, true
}

// Remove deletes member and reports whether it was there.
func (z *ZSet) Remove(member string) bool {
	score, ok := z.scores[member]
	if !ok {
		return false
	}
	z.remove(score, member)
	delete(z.scores, member)
	return true
}

// Rank is the 0-based position of member in ascending order, or in
// descending order when reverse is set.
func (z *ZSet) Rank(member string, reverse bool) (int, bool) {
	score, ok := z.scores[member]
	if !ok {
		return 0, false
	}
	r := z.rankOf(score, member) - 1
	if reverse {
		r = z.length - 1 - r
	}
	return r, true
}

// RangeByRank returns members at positions start..end inclusive, which the
// caller has clamped to 0..Len()-1. With reverse the positions count from the
// highest score and the members come out highest first.
func (z *ZSet) RangeByRank(start, end int, reverse bool) []Member {
	if start > end || start >= z.length {
		return nil
	}
	out := make([]Member, 0, end-start+1)
	if reverse {
		n := z.byRank(z.length - start)
		for i := start; i <= end && n != nil; i++ {
			out = append(out, Member{n.member, n.score})
			n = n.prev
		}
		return out
	}
	n := z.byRank(start + 1)
	for i := start; i <= end && n != nil; i++ {
		out = append(out, Member{n.member, n.score})
		n = n.levels[0].next
	}
	return out
}

// RangeByScore returns the members whose score is in r, skipping offset and
// returning at most count (a negative count means no limit). With reverse the
// members come out highest first.
func (z *ZSet) RangeByScore(r ScoreRange, reverse bool, offset, count int) []Member {
	var out []Member
	if reverse {
		n := z.lastInRange(r)
		for ; n != nil && n != z.head && r.aboveMin(n.score); n = n.prev {
			if offset > 0 {
				offset--
				continue
			}
			if count >= 0 && len(out) >= count {
				break
			}
			out = append(out, Member{n.member, n.score})
		}
		return out
	}
	for n := z.firstInRange(r); n != nil && r.belowMax(n.score); n = n.levels[0].next {
		if offset > 0 {
			offset--
			continue
		}
		if count >= 0 && len(out) >= count {
			break
		}
		out = append(out, Member{n.member, n.score})
	}
	return out
}

// Count returns how many members have a score in r, in O(log n).
func (z *ZSet) Count(r ScoreRange) int {
	first := z.firstInRange(r)
	if first == nil {
		return 0
	}
	last := z.lastInRange(r)
	return z.rankOf(last.score, last.member) - z.rankOf(first.score, first.member) + 1
}

func before(n *node, score float64, member string) bool {
	return n.score < score || (n.score == score && n.member < member)
}

func randomLevel() int {
	lvl := 1
	for lvl < maxLevel && rand.IntN(levelP) == 0 {
		lvl++
	}
	return lvl
}

func (z *ZSet) insert(score float64, member string) {
	var update [maxLevel]*node
	var rank [maxLevel]int // rank[i] is the position of update[i]
	x := z.head
	for i := z.level - 1; i >= 0; i-- {
		if i < z.level-1 {
			rank[i] = rank[i+1]
		}
		for x.levels[i].next != nil && before(x.levels[i].next, score, member) {
			rank[i] += x.levels[i].span
			x = x.levels[i].next
		}
		update[i] = x
	}
	lvl := randomLevel()
	if lvl > z.level {
		for i := z.level; i < lvl; i++ {
			rank[i] = 0
			update[i] = z.head
			update[i].levels[i].span = z.length
		}
		z.level = lvl
	}
	n := &node{member: member, score: score, levels: make([]skipLevel, lvl)}
	for i := range lvl {
		n.levels[i].next = update[i].levels[i].next
		update[i].levels[i].next = n
		n.levels[i].span = update[i].levels[i].span - (rank[0] - rank[i])
		update[i].levels[i].span = rank[0] - rank[i] + 1
	}
	for i := lvl; i < z.level; i++ {
		update[i].levels[i].span++
	}
	if update[0] != z.head {
		n.prev = update[0]
	}
	if next := n.levels[0].next; next != nil {
		next.prev = n
	} else {
		z.tail = n
	}
	z.length++
}

func (z *ZSet) remove(score float64, member string) {
	var update [maxLevel]*node
	x := z.head
	for i := z.level - 1; i >= 0; i-- {
		for x.levels[i].next != nil && before(x.levels[i].next, score, member) {
			x = x.levels[i].next
		}
		update[i] = x
	}
	n := x.levels[0].next
	if n == nil || n.score != score || n.member != member {
		return
	}
	for i := range z.level {
		if update[i].levels[i].next == n {
			update[i].levels[i].span += n.levels[i].span - 1
			update[i].levels[i].next = n.levels[i].next
		} else {
			update[i].levels[i].span--
		}
	}
	if next := n.levels[0].next; next != nil {
		next.prev = n.prev
	} else {
		z.tail = n.prev
	}
	for z.level > 1 && z.head.levels[z.level-1].next == nil {
		z.level--
	}
	z.length--
}

// rankOf is the 1-based position of the member with this score, 0 if absent.
func (z *ZSet) rankOf(score float64, member string) int {
	rank := 0
	x := z.head
	for i := z.level - 1; i >= 0; i-- {
		for next := x.levels[i].next; next != nil && (before(next, score, member) || next.member == member && next.score == score); next = x.levels[i].next {
			rank += x.levels[i].span
			x = next
		}
		if x != z.head && x.member == member {
			return rank
		}
	}
	return 0
}

// byRank returns the node at a 1-based position.
func (z *ZSet) byRank(rank int) *node {
	walked := 0
	x := z.head
	for i := z.level - 1; i >= 0; i-- {
		for x.levels[i].next != nil && walked+x.levels[i].span <= rank {
			walked += x.levels[i].span
			x = x.levels[i].next
		}
		if walked == rank {
			return x
		}
	}
	return nil
}

func (z *ZSet) firstInRange(r ScoreRange) *node {
	x := z.head
	for i := z.level - 1; i >= 0; i-- {
		for x.levels[i].next != nil && !r.aboveMin(x.levels[i].next.score) {
			x = x.levels[i].next
		}
	}
	n := x.levels[0].next
	if n == nil || !r.belowMax(n.score) {
		return nil
	}
	return n
}

func (z *ZSet) lastInRange(r ScoreRange) *node {
	x := z.head
	for i := z.level - 1; i >= 0; i-- {
		for x.levels[i].next != nil && r.belowMax(x.levels[i].next.score) {
			x = x.levels[i].next
		}
	}
	if x == z.head || !r.aboveMin(x.score) {
		return nil
	}
	return x
}
