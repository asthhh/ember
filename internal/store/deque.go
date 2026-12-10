package store

// Deque is a double-ended queue of strings backed by a growable ring buffer:
// push and pop at either end are O(1) amortized, and indexing is O(1).
//
// A plain slice would make LPUSH O(n), because every element has to shift
// right. Real Redis uses a "quicklist", a linked list of compact arrays,
// which also saves memory; a ring buffer is the simplest structure with the
// same time complexity.
type Deque struct {
	buf  []string
	head int // index of the first element in buf
	n    int // number of elements
}

func (d *Deque) Len() int { return d.n }

// At returns the i-th element, 0 being the head. i must be in [0, Len()).
func (d *Deque) At(i int) string { return d.buf[(d.head+i)%len(d.buf)] }

func (d *Deque) PushBack(s string) {
	d.grow()
	d.buf[(d.head+d.n)%len(d.buf)] = s
	d.n++
}

func (d *Deque) PushFront(s string) {
	d.grow()
	d.head = (d.head - 1 + len(d.buf)) % len(d.buf)
	d.buf[d.head] = s
	d.n++
}

// PopFront removes and returns the head. The deque must not be empty.
func (d *Deque) PopFront() string {
	s := d.buf[d.head]
	d.buf[d.head] = "" // let the GC free the string
	d.head = (d.head + 1) % len(d.buf)
	d.n--
	return s
}

// PopBack removes and returns the tail. The deque must not be empty.
func (d *Deque) PopBack() string {
	i := (d.head + d.n - 1) % len(d.buf)
	s := d.buf[i]
	d.buf[i] = ""
	d.n--
	return s
}

func (d *Deque) grow() {
	if d.n < len(d.buf) {
		return
	}
	nb := make([]string, max(8, 2*len(d.buf)))
	for i := 0; i < d.n; i++ {
		nb[i] = d.At(i)
	}
	d.buf, d.head = nb, 0
}
