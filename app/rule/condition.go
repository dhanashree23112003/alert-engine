package rule

// Pair is an operand's value now and on the previous tick or candle.
type Pair struct {
	Cur, Prev       float64
	HasCur, HasPrev bool
}

// Constant is a value that never changes.
func Constant(v float64) Pair { return Pair{Cur: v, Prev: v, HasCur: true, HasPrev: true} }

// Env supplies operand values by their key. An unknown key gives an empty pair.
type Env interface {
	Lookup(key string) Pair
}

// Condition is a node of the condition tree.
type Condition interface {
	Eval(env Env) bool
	visit(func(Operand))
}

type all []Condition

func (a all) Eval(env Env) bool {
	for _, c := range a {
		if !c.Eval(env) {
			return false
		}
	}
	return true
}

func (a all) visit(f func(Operand)) {
	for _, c := range a {
		c.visit(f)
	}
}

type anyOf []Condition

func (a anyOf) Eval(env Env) bool {
	for _, c := range a {
		if c.Eval(env) {
			return true
		}
	}
	return false
}

func (a anyOf) visit(f func(Operand)) {
	for _, c := range a {
		c.visit(f)
	}
}

// operators is the only place that knows what an operator means. A missing value makes any comparison false.
var operators = map[string]func(l, r Pair) bool{
	"gt":  func(l, r Pair) bool { return l.HasCur && r.HasCur && l.Cur > r.Cur },
	"gte": func(l, r Pair) bool { return l.HasCur && r.HasCur && l.Cur >= r.Cur },
	"lt":  func(l, r Pair) bool { return l.HasCur && r.HasCur && l.Cur < r.Cur },
	"lte": func(l, r Pair) bool { return l.HasCur && r.HasCur && l.Cur <= r.Cur },
	"crosses_above": func(l, r Pair) bool {
		return known(l, r) && l.Prev <= r.Prev && l.Cur > r.Cur
	},
	"crosses_below": func(l, r Pair) bool {
		return known(l, r) && l.Prev >= r.Prev && l.Cur < r.Cur
	},
}

func known(l, r Pair) bool { return l.HasCur && r.HasCur && l.HasPrev && r.HasPrev }

type comparison struct {
	left, right Operand
	holds       func(l, r Pair) bool
}

func (c comparison) Eval(env Env) bool {
	return c.holds(c.left.resolve(env), c.right.resolve(env))
}

func (c comparison) visit(f func(Operand)) {
	f(c.left)
	f(c.right)
}

// event is true while the thing it waits for is happening.
type event struct{ operand Operand }

func (e event) Eval(env Env) bool     { return e.operand.resolve(env).HasCur }
func (e event) visit(f func(Operand)) { f(e.operand) }
