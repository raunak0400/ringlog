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

