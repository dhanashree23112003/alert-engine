package rule

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

// ValidationError says what is wrong with a rule and where.
type ValidationError struct{ Reason string }

func (e *ValidationError) Error() string { return e.Reason }

func invalid(path, format string, args ...any) error {
	return &ValidationError{Reason: path + ": " + fmt.Sprintf(format, args...)}
}

const (
	maxSymbols = 10000
	maxName    = 500
)

// Parse reads and validates a rule as sent by a user. The caller sets its ID, user and creation time.
func Parse(body []byte) (*Rule, error) {
	var in struct {
		Name      *string         `json:"name"`
		Symbols   []string        `json:"symbols"`
		Condition json.RawMessage `json:"condition"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&in); err != nil {
		return nil, decodeError(err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, invalid("body", "must be a single JSON object")
	}

	r := &Rule{}
	if in.Name != nil {
		r.Name = *in.Name
	}
	if len(r.Name) > maxName {
		return nil, invalid("name", "must be at most %d bytes", maxName)
	}
	var err error
	if r.Symbols, err = parseSymbols(in.Symbols); err != nil {
		return nil, err
	}
	if len(in.Condition) == 0 {
		return nil, invalid("condition", "is required")
	}
	if r.Condition, err = parseCondition("condition", in.Condition); err != nil {
		return nil, err
	}
	var source bytes.Buffer
	if err := json.Compact(&source, in.Condition); err != nil {
		return nil, invalid("condition", "%v", err)
	}
	r.Source = source.Bytes()
	return r, r.checkSources()
}

func decodeError(err error) error {
	var typeErr *json.UnmarshalTypeError
	switch {
	case errors.As(err, &typeErr) && typeErr.Field != "":
		return invalid(typeErr.Field, "must be %s, got %s", jsonName(typeErr.Type.Kind().String()), typeErr.Value)
	case errors.As(err, &typeErr):
		return invalid("body", "must be a JSON object, got %s", typeErr.Value)
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return invalid("body", "is incomplete JSON")
	default:
		return invalid("body", "is not valid JSON: %v", err)
	}
}

func jsonName(goKind string) string {
	if goKind == "slice" {
		return "an array of strings"
	}
	return "a " + goKind
}

func parseSymbols(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, invalid("symbols", `must list at least one symbol, for example ["EUR/USD"]`)
	}
	if len(in) > maxSymbols {
		return nil, invalid("symbols", "must list at most %d symbols", maxSymbols)
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for i, s := range in {
		at := fmt.Sprintf("symbols[%d]", i)
		s = strings.TrimSpace(s)
		if !IsEval(s) {
			s = strings.ToUpper(s)
		}
		if s == "" || s == EvalPrefix {
			return nil, invalid(at, "must not be empty")
		}
		if len(s) > 100 || strings.ContainsAny(s, ", \t\r\n") {
			return nil, invalid(at, "%q is not a symbol; put each symbol in its own array element", s)
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out, nil
}

func parseCondition(path string, raw json.RawMessage) (Condition, error) {
	fields, err := object(path, raw)
	if err != nil {
		return nil, err
	}
	for _, key := range []string{"all", "any", "news"} {
		value, ok := fields[key]
		if !ok {
			continue
		}
		if len(fields) > 1 {
			return nil, invalid(path, "%q cannot be combined with other keys in one object; nest them inside all or any", key)
		}
		if key == "news" {
			return parseNews(path+".news", value)
		}
		return parseGroup(path+"."+key, key, value)
	}
	return parseComparison(path, fields)
}

func parseGroup(path, key string, raw json.RawMessage) (Condition, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, invalid(path, "must be an array of conditions, got %s", clip(raw))
	}
	if len(items) == 0 {
		return nil, invalid(path, "must contain at least one condition")
	}
	conditions := make([]Condition, len(items))
	for i, item := range items {
		c, err := parseCondition(fmt.Sprintf("%s[%d]", path, i), item)
		if err != nil {
			return nil, err
		}
		conditions[i] = c
	}
	if key == "all" {
		return all(conditions), nil
	}
	return anyOf(conditions), nil
}

func parseNews(path string, raw json.RawMessage) (Condition, error) {
	fields, err := object(path, raw)
	if err != nil {
		return nil, err
	}
	if len(fields) > 0 {
		return nil, invalid(path, `takes no parameters; write {"news": {}}`)
	}
	return event{Operand{Kind: KindNews, Key: NewsKey}}, nil
}

func parseComparison(path string, fields map[string]json.RawMessage) (Condition, error) {
	for _, key := range slices.Sorted(maps.Keys(fields)) {
		if key != "left" && key != "op" && key != "right" {
			return nil, invalid(path, "unknown key %q; a condition is all, any, news, or left, op and right", key)
		}
	}
	left, err := parseOperand(path, "left", fields)
	if err != nil {
		return nil, err
	}
	op, err := text(path, fields, "op")
	if err != nil {
		return nil, err
	}
	holds, ok := operators[op]
	if !ok {
		return nil, invalid(path+".op", "unknown operator %q; use one of %s", op, strings.Join(slices.Sorted(maps.Keys(operators)), ", "))
	}
	right, err := parseOperand(path, "right", fields)
	if err != nil {
		return nil, err
	}
	return comparison{left: left, right: right, holds: holds}, nil
}

func parseOperand(path, side string, fields map[string]json.RawMessage) (Operand, error) {
	path += "." + side
	raw, ok := fields[side]
	if !ok {
		return Operand{}, invalid(path, "is required")
	}
	operand, err := object(path, raw)
	if err != nil {
		return Operand{}, err
	}
	kinds := slices.Sorted(maps.Keys(operandParsers))
	if len(operand) != 1 {
		return Operand{}, invalid(path, "must have exactly one key, one of %v", kinds)
	}
	for kind, value := range operand {
		if parse, ok := operandParsers[Kind(kind)]; ok {
			return parse(path+"."+kind, value)
		}
		return Operand{}, invalid(path, "unknown operand %q; use one of %v", kind, kinds)
	}
	panic("unreachable: the operand has exactly one key")
}

// checkSources rejects rules whose operands cannot be checked together.
func (r *Rule) checkSources() error {
	var daily, stream *Operand
	for _, o := range r.Operands() {
		if o.daily() {
			daily = &o
		}
		if o.onStream() {
			stream = &o
		}
	}
	if daily != nil && stream != nil {
		return invalid("condition", "%s is checked on daily candles and %s on every tick; split them into two rules", daily.Key, stream.Key)
	}
	if daily != nil {
		for i, s := range r.Symbols {
			if IsEval(s) {
				return invalid(fmt.Sprintf("symbols[%d]", i), "%s only has ticks, so it cannot be used with %s", s, daily.Key)
			}
		}
	}
	return nil
}

func object(path string, raw json.RawMessage) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return nil, invalid(path, "must be a JSON object, got %s", clip(raw))
	}
	return fields, nil
}

func text(path string, fields map[string]json.RawMessage, key string) (string, error) {
	path += "." + key
	raw, ok := fields[key]
	if !ok {
		return "", invalid(path, "is required")
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil || s == "" {
		return "", invalid(path, "must be a non-empty string, got %s", clip(raw))
	}
	return s, nil
}

func clip(raw json.RawMessage) string {
	const limit = 60
	if len(raw) > limit {
		return string(raw[:limit]) + "..."
	}
	return string(raw)
}

// Invalid returns a ValidationError.
func Invalid(path, format string, args ...any) error { return invalid(path, format, args...) }
