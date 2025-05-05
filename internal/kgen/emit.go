package kgen

import (
	"bytes"
	"fmt"
	"go/format"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

// emitter writes the Go source for one message.
type emitter struct {
	buf      bytes.Buffer
	msg      *Message
	usedFlex bool
}

func (e *emitter) p(format string, args ...any) {
	fmt.Fprintf(&e.buf, format, args...)
	e.buf.WriteByte('\n')
}

var goPrim = map[string]string{
	"bool": "bool", "int8": "int8", "int16": "int16", "uint16": "uint16", "int32": "int32",
	"uint32": "uint32", "int64": "int64", "float64": "float64", "uuid": "[16]byte",
	"string": "string", "bytes": "[]byte", "records": "[]byte",
}

// rwName is the Reader/Writer method for a fixed-width primitive.
var rwName = map[string]string{
	"bool": "Bool", "int8": "Int8", "int16": "Int16", "uint16": "Uint16", "int32": "Int32",
	"uint32": "Uint32", "int64": "Int64", "float64": "Float64", "uuid": "UUID",
}

func isBytes(f *Field) bool { return f.Base == "bytes" || f.Base == "records" }

// elemType is the Go type of the field, or of one element when it is an array.
func elemType(f *Field) string {
	if f.Base == "struct" {
		return f.Struct.GoName
	}
	return goPrim[f.Base]
}

func goType(f *Field) string {
	switch {
	case f.Array:
		return "[]" + elemType(f)
	case f.Base == "string" && !f.Nullable.none:
		return "*string"
	case f.Base == "struct" && !f.Nullable.none:
		return "*" + f.Struct.GoName
	}
	return elemType(f)
}

// flexExpr is the Go expression "this field uses the compact encodings".
func (e *emitter) flexExpr(f *Field, inTag bool) string {
	if inTag {
		return "true" // tagged fields exist only in flexible versions
	}
	if f.FlexOver != nil {
		c := f.FlexOver.cond(e.msg.Valid)
		if c == "true" || c == "false" {
			return c
		}
		return "(" + c + ")"
	}
	c := e.msg.Flexible.cond(e.msg.Valid)
	if c == "true" || c == "false" {
		return c
	}
	e.usedFlex = true
	return "flex"
}

// defaultLit is the Go literal of the field's default value and whether it differs
// from the Go zero value of the field's type.
func defaultLit(f *Field) (lit string, nonZero bool, err error) {
	isNull := f.HasDef && f.Default == "null"
	switch {
	case f.Array:
		if !f.Nullable.none && !isNull {
			return "[]" + elemType(f) + "{}", true, nil
		}
		return "nil", false, nil
	case f.Base == "string":
		text := ""
		if f.HasDef && !isNull {
			text = f.Default
		}
		if f.Nullable.none {
			return strconv.Quote(text), text != "", nil
		}
		if isNull {
			return "nil", false, nil
		}
		return "Str(" + strconv.Quote(text) + ")", true, nil
	case isBytes(f):
		if f.Base == "records" || isNull || f.Nullable.none {
			return "nil", false, nil
		}
		return "[]byte{}", true, nil
	case f.Base == "struct":
		if f.Nullable.none {
			return "", true, nil // handled by calling SetDefaults on the nested struct
		}
		if isNull {
			return "nil", false, nil
		}
		return "", false, fmt.Errorf("nullable struct %s without a null default is not supported", f.Name)
	case f.Base == "bool":
		v := f.HasDef && strings.EqualFold(f.Default, "true")
		return strconv.FormatBool(v), v, nil
	case f.Base == "uuid":
		if f.HasDef {
			return "", false, fmt.Errorf("uuid default on %s is not supported", f.Name)
		}
		return "[16]byte{}", false, nil
	case f.Base == "float64":
		if !f.HasDef {
			return "0", false, nil
		}
		v, err := strconv.ParseFloat(f.Default, 64)
		return strconv.FormatFloat(v, 'g', -1, 64), v != 0, err
	}
	if !f.HasDef {
		return "0", false, nil
	}
	if f.Base == "uint16" || f.Base == "uint32" {
		v, err := strconv.ParseUint(f.Default, 0, 32)
		return strconv.FormatUint(v, 10), v != 0, err
	}
	v, err := strconv.ParseInt(f.Default, 0, 64)
	return strconv.FormatInt(v, 10), v != 0, err
}

// nonDefault is the Go condition "x differs from the field's default".
func nonDefault(f *Field, x string) string {
	isNull := f.HasDef && f.Default == "null"
	lit, _, _ := defaultLit(f)
	switch {
	case f.Array || isBytes(f):
		if f.Nullable.none {
			return "len(" + x + ") != 0"
		}
		if isNull || f.Base == "records" {
			return x + " != nil"
		}
		return "(" + x + " == nil || len(" + x + ") != 0)"
	case f.Base == "string":
		if f.Nullable.none {
			return x + " != " + lit
		}
		if isNull {
			return x + " != nil"
		}
		text := ""
		if f.HasDef {
			text = f.Default
		}
		return "(" + x + " == nil || *" + x + " != " + strconv.Quote(text) + ")"
	case f.Base == "struct":
		if f.Nullable.none {
			return "!" + x + ".IsDefault()"
		}
		return x + " != nil"
	case f.Base == "bool":
		if lit == "true" {
			return "!" + x
		}
		return x
	case f.Base == "uuid":
		return x + " != ([16]byte{})"
	}
	return x + " != " + lit
}

func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// ---------------------------------------------------------------- per-value code

// encodeValue writes the code that encodes field f held in expression x. `within`
// is the version range already established by enclosing conditions.
func (e *emitter) encodeValue(f *Field, x string, within vrange, inTag bool) {
	flex := e.flexExpr(f, inTag)
	nc := f.Nullable.cond(within)
	if f.Array {
		loop := func() {
			e.p("w.ArrayLen(%s, len(%s))", flex, x)
			e.p("for i := range %s {", x)
			switch {
			case f.Base == "struct":
				e.p("%s[i].Encode(w, version)", x)
			case f.Base == "string":
				e.p("w.String(%s, %s[i])", flex, x)
			case isBytes(f):
				e.p("w.Bytes(%s, %s[i])", flex, x)
			default:
				e.p("w.%s(%s[i])", rwName[f.Base], x)
			}
			e.p("}")
		}
		switch nc {
		case "false":
			loop()
		case "true":
			e.p("if %s == nil {", x)
			e.p("w.ArrayLen(%s, -1)", flex)
			e.p("} else {")
			loop()
			e.p("}")
		default:
			e.p("if %s == nil && %s {", x, nc)
			e.p("w.ArrayLen(%s, -1)", flex)
			e.p("} else {")
			loop()
			e.p("}")
		}
		return
	}
	switch {
	case f.Base == "string":
		switch {
		case f.Nullable.none:
			e.p("w.String(%s, %s)", flex, x)
		case nc == "true":
			e.p("w.NullableString(%s, %s)", flex, x)
		case nc == "false":
			e.p("w.String(%s, derefString(%s))", flex, x)
		default:
			e.p("if %s {", nc)
			e.p("w.NullableString(%s, %s)", flex, x)
			e.p("} else {")
			e.p("w.String(%s, derefString(%s))", flex, x)
			e.p("}")
		}
	case isBytes(f):
		switch nc {
		case "true":
			e.p("w.NullableBytes(%s, %s)", flex, x)
		case "false":
			e.p("w.Bytes(%s, %s)", flex, x)
		default:
			e.p("if %s {", nc)
			e.p("w.NullableBytes(%s, %s)", flex, x)
			e.p("} else {")
			e.p("w.Bytes(%s, %s)", flex, x)
			e.p("}")
		}
	case f.Base == "struct":
		if f.Nullable.none {
			e.p("%s.Encode(w, version)", x)
		} else {
			e.p("if %s == nil {", x)
			e.p("w.Int8(-1)")
			e.p("} else {")
			e.p("w.Int8(1)")
			e.p("%s.Encode(w, version)", x)
			e.p("}")
		}
	default:
		e.p("w.%s(%s)", rwName[f.Base], x)
	}
}

func (e *emitter) decodeValue(f *Field, x string, within vrange, inTag bool) {
	flex := e.flexExpr(f, inTag)
	nc := f.Nullable.cond(within)
	if f.Array {
		e.p("if n := r.ArrayLen(%s); n < 0 {", flex)
		switch nc {
		case "true":
			e.p("%s = nil", x)
		case "false":
			e.p("r.Fail(\"null array in non-nullable field %s\")", f.Name)
		default:
			e.p("%s = nil", x)
			e.p("if !(%s) {", nc)
			e.p("r.Fail(\"null array in non-nullable field %s\")", f.Name)
			e.p("}")
		}
		e.p("} else {")
		e.p("%s = make([]%s, n)", x, elemType(f))
		e.p("for i := range %s {", x)
		switch {
		case f.Base == "struct":
			e.p("%s[i].Decode(r, version)", x)
		case f.Base == "string":
			e.p("%s[i] = r.String(%s)", x, flex)
		case isBytes(f):
			e.p("%s[i] = r.Bytes(%s)", x, flex)
		default:
			e.p("%s[i] = r.%s()", x, rwName[f.Base])
		}
		e.p("}")
		e.p("}")
		return
	}
	switch {
	case f.Base == "string":
		switch {
		case f.Nullable.none:
			e.p("%s = r.String(%s)", x, flex)
		case nc == "true":
			e.p("%s = r.NullableString(%s)", x, flex)
		case nc == "false":
			e.p("%s = Str(r.String(%s))", x, flex)
		default:
			e.p("if %s {", nc)
			e.p("%s = r.NullableString(%s)", x, flex)
			e.p("} else {")
			e.p("%s = Str(r.String(%s))", x, flex)
			e.p("}")
		}
	case isBytes(f):
		switch nc {
		case "true":
			e.p("%s = r.NullableBytes(%s)", x, flex)
		case "false":
			e.p("%s = r.Bytes(%s)", x, flex)
		default:
			e.p("if %s {", nc)
			e.p("%s = r.NullableBytes(%s)", x, flex)
			e.p("} else {")
			e.p("%s = r.Bytes(%s)", x, flex)
			e.p("}")
		}
	case f.Base == "struct":
		if f.Nullable.none {
			e.p("%s.Decode(r, version)", x)
		} else {
			e.p("if r.Int8() < 0 {")
			e.p("%s = nil", x)
			e.p("} else {")
			e.p("%s = new(%s)", x, f.Struct.GoName)
			e.p("%s.Decode(r, version)", x)
			e.p("}")
		}
	default:
		e.p("%s = r.%s()", x, rwName[f.Base])
	}
}

// ---------------------------------------------------------------- per-struct code

func taggedFields(s *Struct) []*Field {
	var out []*Field
	for _, f := range s.Fields {
		if f.HasTag {
			out = append(out, f)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Tag < out[j].Tag })
	return out
}

