package jsonrpc2

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// ctxType and errType are cached for reflect signature checks.
var (
	ctxType = reflect.TypeOf((*context.Context)(nil)).Elem()
	errType = reflect.TypeOf((*error)(nil)).Elem()
)

// methodType is a registered handler on a service.
//
// Accepted signatures:
//
//	func (r *R) Method(ctx context.Context, args T1, reply *T2) error
//	func (r *R) Method(ctx context.Context, args *T1, reply *T2) error
//
// T1 is decoded from Request.Params; T2 is JSON-encoded into Response.Result.
type methodType struct {
	method    reflect.Method
	argsType  reflect.Type // non-pointer element type of the args parameter
	argsIsPtr bool         // whether the method expects a pointer
	replyType reflect.Type // non-pointer element type of the reply parameter (always *T)
}

// service is a registered receiver.
type service struct {
	name    string
	rcvr    reflect.Value
	typ     reflect.Type
	methods map[string]*methodType
}

// Registry maps "Service.Method" strings to reflection metadata.
type Registry struct {
	mu       sync.RWMutex
	services map[string]*service
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return &Registry{services: make(map[string]*service)}
}

// Register scans rcvr for eligible methods and registers them under rcvr's
// concrete type name (e.g. *Arith → "Arith"). Non-conforming methods are
// silently skipped, matching net/rpc.
//
// Names starting with "rpc." are reserved by the spec and rejected.
func (r *Registry) Register(rcvr any) error {
	return r.register(rcvr, "", false)
}

// RegisterName is like Register but uses the given service name.
func (r *Registry) RegisterName(name string, rcvr any) error {
	return r.register(rcvr, name, true)
}

func (r *Registry) register(rcvr any, name string, useName bool) error {
	if rcvr == nil {
		return fmt.Errorf("jsonrpc2: Register: nil receiver")
	}
	v := reflect.ValueOf(rcvr)
	t := reflect.TypeOf(rcvr)
	if !useName {
		name = indirectTypeName(t)
	}
	if name == "" {
		return fmt.Errorf("jsonrpc2: Register: no service name for type %s", t)
	}
	if !isExported(name) && !useName {
		return fmt.Errorf("jsonrpc2: Register: type %s is not exported", name)
	}
	if strings.HasPrefix(name, "rpc.") {
		return fmt.Errorf("jsonrpc2: Register: service name %q uses reserved prefix %q", name, "rpc.")
	}

	methods := suitableMethods(t)
	if len(methods) == 0 {
		// Try the value type in case the caller passed a value where the
		// method set lives on the pointer.
		if t.Kind() != reflect.Ptr {
			methods = suitableMethods(reflect.PtrTo(t))
		}
	}
	if len(methods) == 0 {
		return fmt.Errorf("jsonrpc2: Register: type %s has no exported methods with a suitable signature", name)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.services[name]; dup {
		return fmt.Errorf("jsonrpc2: Register: service %q already registered", name)
	}
	r.services[name] = &service{name: name, rcvr: v, typ: t, methods: methods}
	return nil
}

// Lookup resolves a "Service.Method" string. It returns nil if either the
// service or the method is unknown.
func (r *Registry) Lookup(fullName string) (*service, *methodType) {
	dot := strings.LastIndex(fullName, ".")
	if dot < 0 {
		return nil, nil
	}
	svcName, mName := fullName[:dot], fullName[dot+1:]
	r.mu.RLock()
	defer r.mu.RUnlock()
	svc, ok := r.services[svcName]
	if !ok {
		return nil, nil
	}
	m, ok := svc.methods[mName]
	if !ok {
		return svc, nil
	}
	return svc, m
}

// suitableMethods returns the methods of t that match one of the accepted
// signatures. Non-matching methods are skipped.
func suitableMethods(t reflect.Type) map[string]*methodType {
	out := make(map[string]*methodType)
	for i := 0; i < t.NumMethod(); i++ {
		m := t.Method(i)
		mt := m.Type
		if !m.IsExported() {
			continue
		}
		// Signature: (receiver, context.Context, args, *reply) error
		if mt.NumIn() != 4 || mt.NumOut() != 1 {
			continue
		}
		if mt.In(1) != ctxType {
			continue
		}
		argsT := mt.In(2)
		argsIsPtr := argsT.Kind() == reflect.Ptr
		argsElem := argsT
		if argsIsPtr {
			argsElem = argsT.Elem()
		}
		if !isExportedOrBuiltin(argsElem) {
			continue
		}
		replyT := mt.In(3)
		if replyT.Kind() != reflect.Ptr {
			continue
		}
		if !isExportedOrBuiltin(replyT.Elem()) {
			continue
		}
		if mt.Out(0) != errType {
			continue
		}
		out[m.Name] = &methodType{
			method:    m,
			argsType:  argsElem,
			argsIsPtr: argsIsPtr,
			replyType: replyT.Elem(),
		}
	}
	return out
}

// call invokes the method with decoded params, returning either the encoded
// result or a JSON-RPC error.
//
// A panic inside the handler is recovered and translated to -32603.
func (svc *service) call(ctx context.Context, m *methodType, params json.RawMessage) (json.RawMessage, *Error) {
	// Prepare args.
	argsPtr := reflect.New(m.argsType) // *T
	if len(params) > 0 {
		if err := decodeParams(params, argsPtr.Interface(), m.argsType); err != nil {
			return nil, ErrInvalidParams(err.Error())
		}
	}
	argsVal := argsPtr
	if !m.argsIsPtr {
		argsVal = argsPtr.Elem()
	}
	reply := reflect.New(m.replyType)

	var (
		out    []reflect.Value
		panicE any
	)
	func() {
		defer func() {
			if p := recover(); p != nil {
				panicE = p
			}
		}()
		out = m.method.Func.Call([]reflect.Value{svc.rcvr, reflect.ValueOf(ctx), argsVal, reply})
	}()
	if panicE != nil {
		return nil, ErrInternal(fmt.Sprintf("panic: %v", panicE))
	}
	if errI := out[0].Interface(); errI != nil {
		if je, ok := errI.(*Error); ok {
			return nil, je
		}
		return nil, NewError(CodeServerErrorMax, errI.(error).Error(), nil)
	}
	buf, err := json.Marshal(reply.Elem().Interface())
	if err != nil {
		return nil, ErrInternal(fmt.Sprintf("marshal result: %v", err))
	}
	return buf, nil
}

// decodeParams decodes params into targetPtr (a *T).
//
// If params is a JSON object, it is unmarshaled directly.
// If params is a JSON array and T is a struct, elements are matched positionally
// to T's exported fields in declaration order.
// If T is a slice or other non-struct, params is unmarshaled directly.
func decodeParams(params json.RawMessage, targetPtr any, argsType reflect.Type) error {
	trimmed := trimSpace(params)
	if len(trimmed) == 0 {
		return nil
	}
	switch trimmed[0] {
	case '{':
		return json.Unmarshal(params, targetPtr)
	case '[':
		if argsType.Kind() == reflect.Struct {
			return decodePositional(params, targetPtr, argsType)
		}
		return json.Unmarshal(params, targetPtr)
	default:
		return fmt.Errorf(`"params" must be array or object`)
	}
}

// decodePositional decodes a JSON array into a struct by field declaration order.
// Extra array elements are an error; missing tail elements leave zero values.
func decodePositional(params json.RawMessage, targetPtr any, argsType reflect.Type) error {
	var raws []json.RawMessage
	if err := json.Unmarshal(params, &raws); err != nil {
		return err
	}
	// Collect exported fields in declaration order.
	v := reflect.ValueOf(targetPtr).Elem()
	exported := make([]int, 0, argsType.NumField())
	for i := 0; i < argsType.NumField(); i++ {
		if argsType.Field(i).IsExported() {
			exported = append(exported, i)
		}
	}
	if len(raws) > len(exported) {
		return fmt.Errorf("positional params: got %d values, want at most %d", len(raws), len(exported))
	}
	for i, raw := range raws {
		fv := v.Field(exported[i])
		if err := json.Unmarshal(raw, fv.Addr().Interface()); err != nil {
			return fmt.Errorf("positional param %d: %v", i, err)
		}
	}
	return nil
}

func trimSpace(b []byte) []byte {
	for len(b) > 0 && (b[0] == ' ' || b[0] == '\t' || b[0] == '\r' || b[0] == '\n') {
		b = b[1:]
	}
	return b
}

func indirectTypeName(t reflect.Type) string {
	for t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return t.Name()
}

func isExported(name string) bool {
	if name == "" {
		return false
	}
	r, _ := utf8.DecodeRuneInString(name)
	return unicode.IsUpper(r)
}

func isExportedOrBuiltin(t reflect.Type) bool {
	for t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if t.PkgPath() == "" {
		return true // builtin
	}
	return isExported(t.Name())
}
