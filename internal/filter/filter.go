// Package filter evaluates a set of rules against a decoded Avro record
// represented as map[string]interface{}.
//
// Field paths use dot-notation ("user.profile.status").
// Avro union wrappers (map[string]interface{}{"string":"value"}) are
// automatically unwrapped so callers use plain field names without needing
// to know the union discriminator.
package filter

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"kafka-avro-filter/internal/config"
)

// Engine evaluates filter rules against Avro records.
// Zero-value Engine (no rules) passes every message.
type Engine struct {
	rules []compiledRule
	mode  string // "and" | "or"
}

type compiledRule struct {
	field    []string // dot-split path segments
	op       string
	strVal   string
	numVal   float64
	rxVal    *regexp.Regexp
}

// New compiles the given rules into an Engine.
func New(rules []config.FilterRule, mode string) (*Engine, error) {
	cr := make([]compiledRule, 0, len(rules))
	for _, r := range rules {
		c := compiledRule{
			field:  strings.Split(r.Field, "."),
			op:     r.Op,
			strVal: r.Value,
		}
		switch r.Op {
		case "gt", "gte", "lt", "lte":
			n, err := strconv.ParseFloat(r.Value, 64)
			if err != nil {
				return nil, fmt.Errorf("rule [field=%s op=%s]: value must be numeric, got %q", r.Field, r.Op, r.Value)
			}
			c.numVal = n
		case "regex":
			rx, err := regexp.Compile(r.Value)
			if err != nil {
				return nil, fmt.Errorf("rule [field=%s op=regex]: %w", r.Field, err)
			}
			c.rxVal = rx
		case "eq", "ne", "contains", "not_contains", "prefix", "suffix", "exists", "not_exists":
			// no pre-processing needed
		default:
			return nil, fmt.Errorf("rule [field=%s]: unknown op %q", r.Field, r.Op)
		}
		cr = append(cr, c)
	}
	return &Engine{rules: cr, mode: mode}, nil
}

// Match returns true when the record should be forwarded.
// With no rules, every message passes.
func (e *Engine) Match(record map[string]interface{}) bool {
	if len(e.rules) == 0 {
		return true
	}
	for _, r := range e.rules {
		hit := r.evaluate(record)
		if e.mode == "or" && hit {
			return true
		}
		if e.mode != "or" && !hit {
			return false
		}
	}
	return e.mode != "or" // AND: all passed; OR: none passed
}

func (r *compiledRule) evaluate(record map[string]interface{}) bool {
	raw := walkPath(record, r.field)
	val := unwrapUnion(raw)

	switch r.op {
	case "exists":
		return val != nil
	case "not_exists":
		return val == nil
	case "eq":
		return stringify(val) == r.strVal
	case "ne":
		return stringify(val) != r.strVal
	case "contains":
		return strings.Contains(stringify(val), r.strVal)
	case "not_contains":
		return !strings.Contains(stringify(val), r.strVal)
	case "prefix":
		return strings.HasPrefix(stringify(val), r.strVal)
	case "suffix":
		return strings.HasSuffix(stringify(val), r.strVal)
	case "regex":
		return r.rxVal.MatchString(stringify(val))
	case "gt", "gte", "lt", "lte":
		n, err := toFloat64(val)
		if err != nil {
			return false
		}
		switch r.op {
		case "gt":
			return n > r.numVal
		case "gte":
			return n >= r.numVal
		case "lt":
			return n < r.numVal
		case "lte":
			return n <= r.numVal
		}
	}
	return false
}

// walkPath traverses nested maps following dot-split path segments.
func walkPath(record map[string]interface{}, path []string) interface{} {
	var cur interface{} = record
	for _, key := range path {
		m, ok := cur.(map[string]interface{})
		if !ok {
			return nil
		}
		cur = m[key]
	}
	return cur
}

// unwrapUnion strips Avro union discriminators.
// Avro encodes a union value as {"typeName": actualValue}; we unwrap that so
// filter rules can reference plain field names regardless of nullability.
func unwrapUnion(v interface{}) interface{} {
	m, ok := v.(map[string]interface{})
	if !ok || len(m) != 1 {
		return v
	}
	for _, inner := range m {
		return inner
	}
	return v
}

func stringify(v interface{}) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

func toFloat64(v interface{}) (float64, error) {
	switch n := v.(type) {
	case float64:
		return n, nil
	case float32:
		return float64(n), nil
	case int:
		return float64(n), nil
	case int32:
		return float64(n), nil
	case int64:
		return float64(n), nil
	case string:
		return strconv.ParseFloat(n, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to float64", v)
	}
}
