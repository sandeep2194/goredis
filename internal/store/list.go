package store

// List is a double-ended queue on a ring buffer: pushes and pops at either end
// are O(1) amortised, which a plain slice cannot give for the front.
type List struct {
	buf  []string
	head int // index of the first element
	n    int
}

// Len is the number of elements.
func (l *List) Len() int { return l.n }

func (l *List) idx(i int) int { return (l.head + i) % len(l.buf) }

func (l *List) grow() {
	if l.n < len(l.buf) {
		return
	}
	next := make([]string, max(8, 2*len(l.buf)))
	for i := range l.n {
		next[i] = l.buf[l.idx(i)]
	}
	l.buf, l.head = next, 0
}

// PushFront adds v at the head.
func (l *List) PushFront(v string) {
	l.grow()
	l.head = (l.head - 1 + len(l.buf)) % len(l.buf)
	l.buf[l.head] = v
	l.n++
}

// PushBack adds v at the tail.
func (l *List) PushBack(v string) {
	l.grow()
	l.buf[l.idx(l.n)] = v
	l.n++
}

// PopFront removes and returns the head.
func (l *List) PopFront() (string, bool) {
	if l.n == 0 {
		return "", false
	}
	v := l.buf[l.head]
	l.buf[l.head] = "" // let the string be collected
	l.head = (l.head + 1) % len(l.buf)
	l.n--
	return v, true
}

// PopBack removes and returns the tail.
func (l *List) PopBack() (string, bool) {
	if l.n == 0 {
		return "", false
	}
	i := l.idx(l.n - 1)
	v := l.buf[i]
	l.buf[i] = ""
	l.n--
	return v, true
}

// At returns element i, 0-based; i must be in range.
func (l *List) At(i int) string { return l.buf[l.idx(i)] }

// Set replaces element i, which must be in range.
func (l *List) Set(i int, v string) { l.buf[l.idx(i)] = v }

// Slice returns a copy of elements start..end inclusive; both must be in
// range and start <= end.
func (l *List) Slice(start, end int) []string {
	out := make([]string, 0, end-start+1)
	for i := start; i <= end; i++ {
		out = append(out, l.At(i))
	}
	return out
}

// Trim keeps only elements start..end inclusive. start > end empties the list.
func (l *List) Trim(start, end int) {
	if start > end {
		*l = List{}
		return
	}
	for range start {
		l.PopFront()
	}
	for l.n > end-start+1 {
		l.PopBack()
	}
}
