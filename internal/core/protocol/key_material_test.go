package protocol

import (
	"bytes"
	"crypto/mlkem"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// key_material_test.go pins the byte layout of both directions of the
// key_material datagram and the strictness of their parsers: every field is
// checked, the length is exact, and the request's padding is zero.

func testEncapsulationKey(t *testing.T) []byte {
	t.Helper()
	dk, err := mlkem.GenerateKey768()
	if err != nil {
		t.Fatalf("generate ML-KEM key: %v", err)
	}
	return dk.EncapsulationKey().Bytes()
}

func TestKeyMaterialPayloadLength(t *testing.T) {
	length, err := KeyMaterialPayloadLen(domain.LayerKindMLKEM768)
	if err != nil || length != 1195 {
		t.Fatalf("KeyMaterialPayloadLen(mlkem768) = %d, %v; want 1195", length, err)
	}
	if _, err := KeyMaterialPayloadLen(domain.LayerKindClassic); !errors.Is(err, ErrKeyMaterialKindUnsupported) {
		t.Fatalf("KeyMaterialPayloadLen(classic) = %v, want ErrKeyMaterialKindUnsupported", err)
	}
	if length > domain.DatagramControlPayloadCap {
		t.Fatalf("payload %d does not fit the control class cap %d", length, domain.DatagramControlPayloadCap)
	}
}

func TestKeyMaterialRequestLayout(t *testing.T) {
	raw, err := KeyMaterialRequest{Kind: domain.LayerKindMLKEM768, Gen: 1}.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	if len(raw) != 1195 {
		t.Fatalf("request is %d bytes, want 1195: request and response of one kind are equal in length", len(raw))
	}
	header := []byte{1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 1}
	if !bytes.Equal(raw[:len(header)], header) {
		t.Fatalf("header = %x, want %x", raw[:len(header)], header)
	}
	if !bytes.Equal(raw[len(header):], make([]byte, len(raw)-len(header))) {
		t.Fatal("padding is not zero")
	}
}

func TestKeyMaterialResponseLayout(t *testing.T) {
	ek := testEncapsulationKey(t)
	key, err := domain.NewLayerPublicKey(domain.LayerKindMLKEM768, 1, ek)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := KeyMaterialResponse{Key: key}.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	header := []byte{1, 2, 1, 0, 0, 0, 0, 0, 0, 0, 1}
	if len(raw) != 1195 || !bytes.Equal(raw[:len(header)], header) || !bytes.Equal(raw[len(header):], ek) {
		t.Fatalf("response = %d bytes with header %x, want v ∥ op=2 ∥ kind ∥ gen ∥ ek", len(raw), raw[:len(header)])
	}
}

func TestKeyMaterialRoundTrip(t *testing.T) {
	request := KeyMaterialRequest{Kind: domain.LayerKindMLKEM768, Gen: 1}
	raw, err := request.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var parsedRequest KeyMaterialRequest
	if err := parsedRequest.UnmarshalBinary(raw); err != nil || parsedRequest != request {
		t.Fatalf("request round trip = %+v, %v; want %+v", parsedRequest, err, request)
	}

	key, err := domain.NewLayerPublicKey(domain.LayerKindMLKEM768, 1, testEncapsulationKey(t))
	if err != nil {
		t.Fatal(err)
	}
	raw, err = KeyMaterialResponse{Key: key}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var parsedResponse KeyMaterialResponse
	if err := parsedResponse.UnmarshalBinary(raw); err != nil {
		t.Fatalf("response round trip: %v", err)
	}
	if parsedResponse.Key.KID != key.KID || !bytes.Equal(parsedResponse.Key.EK, key.EK) ||
		parsedResponse.Key.Kind != key.Kind || parsedResponse.Key.Gen != key.Gen {
		t.Fatalf("response round trip = %+v, want %+v", parsedResponse.Key, key)
	}
	// The decoded key owns its bytes: the frame buffer may be reused.
	raw[len(raw)-1] ^= 0xff
	if parsedResponse.Key.Validate() != nil {
		t.Fatal("the parsed key aliases the payload buffer")
	}
}

func TestKeyMaterialMarshalRefusesWhatNoReceiverAccepts(t *testing.T) {
	if _, err := (KeyMaterialRequest{Kind: domain.LayerKindClassic, Gen: 1}).MarshalBinary(); !errors.Is(err, ErrKeyMaterialKindUnsupported) {
		t.Fatalf("classic request = %v", err)
	}
	if _, err := (KeyMaterialRequest{Kind: domain.LayerKindMLKEM768, Gen: domain.MaxSupportedLayerGen + 1}).MarshalBinary(); !errors.Is(err, domain.ErrUnsupportedLayerGeneration) {
		t.Fatalf("unsupported generation request = %v", err)
	}
	short, err := domain.NewLayerPublicKey(domain.LayerKindMLKEM768, 1, []byte("short"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := (KeyMaterialResponse{Key: short}).MarshalBinary(); !errors.Is(err, ErrKeyMaterialMalformed) {
		t.Fatalf("short key response = %v", err)
	}
	if _, err := (KeyMaterialResponse{}).MarshalBinary(); err == nil {
		t.Fatal("a zero key was encoded")
	}
}

// TestKeyMaterialParsersAreStrict: one mutation per field, each refused with
// its own sentinel.
func TestKeyMaterialParsersAreStrict(t *testing.T) {
	request, err := KeyMaterialRequest{Kind: domain.LayerKindMLKEM768, Gen: 1}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	key, err := domain.NewLayerPublicKey(domain.LayerKindMLKEM768, 1, testEncapsulationKey(t))
	if err != nil {
		t.Fatal(err)
	}
	response, err := KeyMaterialResponse{Key: key}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	mutate := func(base []byte, change func([]byte) []byte) []byte {
		return change(bytes.Clone(base))
	}
	setGen := func(gen uint64) func([]byte) []byte {
		return func(b []byte) []byte { binary.BigEndian.PutUint64(b[3:11], gen); return b }
	}
	cases := map[string]struct {
		payload []byte
		want    error
	}{
		"empty":                     {nil, ErrKeyMaterialMalformed},
		"header only":               {request[:11], ErrKeyMaterialMalformed},
		"one byte short":            {request[:len(request)-1], ErrKeyMaterialMalformed},
		"one byte long":             {append(bytes.Clone(request), 0), ErrKeyMaterialMalformed},
		"version 2":                 {mutate(request, func(b []byte) []byte { b[0] = 2; return b }), ErrKeyMaterialVersionUnsupported},
		"version 0":                 {mutate(request, func(b []byte) []byte { b[0] = 0; return b }), ErrKeyMaterialVersionUnsupported},
		"response op":               {mutate(request, func(b []byte) []byte { b[1] = 2; return b }), ErrKeyMaterialOpMismatch},
		"unknown op":                {mutate(request, func(b []byte) []byte { b[1] = 3; return b }), ErrKeyMaterialOpMismatch},
		"classic kind":              {mutate(request, func(b []byte) []byte { b[2] = 0; return b }), ErrKeyMaterialKindUnsupported},
		"unknown kind":              {mutate(request, func(b []byte) []byte { b[2] = 9; return b }), ErrKeyMaterialKindUnsupported},
		"zero gen":                  {mutate(request, setGen(0)), domain.ErrInvalidLayerGeneration},
		"gen above the build":       {mutate(request, setGen(uint64(domain.MaxSupportedLayerGen)+1)), domain.ErrUnsupportedLayerGeneration},
		"gen above the range":       {mutate(request, setGen(uint64(domain.LastLayerGeneration)+1)), domain.ErrInvalidLayerGeneration},
		"non-zero padding":          {mutate(request, func(b []byte) []byte { b[len(b)-1] = 1; return b }), ErrKeyMaterialMalformed},
		"non-zero padding at start": {mutate(request, func(b []byte) []byte { b[11] = 1; return b }), ErrKeyMaterialMalformed},
	}
	for name, tc := range cases {
		t.Run("request/"+name, func(t *testing.T) {
			var parsed KeyMaterialRequest
			if err := parsed.UnmarshalBinary(tc.payload); !errors.Is(err, tc.want) {
				t.Fatalf("UnmarshalBinary = %v, want %v", err, tc.want)
			}
			if parsed != (KeyMaterialRequest{}) {
				t.Fatalf("a refused payload left %+v in the receiver", parsed)
			}
		})
	}

	responseCases := map[string]struct {
		payload []byte
		want    error
	}{
		"one byte short":      {response[:len(response)-1], ErrKeyMaterialMalformed},
		"one byte long":       {append(bytes.Clone(response), 0), ErrKeyMaterialMalformed},
		"version 2":           {mutate(response, func(b []byte) []byte { b[0] = 2; return b }), ErrKeyMaterialVersionUnsupported},
		"request op":          {mutate(response, func(b []byte) []byte { b[1] = 1; return b }), ErrKeyMaterialOpMismatch},
		"classic kind":        {mutate(response, func(b []byte) []byte { b[2] = 0; return b }), ErrKeyMaterialKindUnsupported},
		"zero gen":            {mutate(response, setGen(0)), domain.ErrInvalidLayerGeneration},
		"gen above the build": {mutate(response, setGen(uint64(domain.MaxSupportedLayerGen)+1)), domain.ErrUnsupportedLayerGeneration},
	}
	for name, tc := range responseCases {
		t.Run("response/"+name, func(t *testing.T) {
			var parsed KeyMaterialResponse
			if err := parsed.UnmarshalBinary(tc.payload); !errors.Is(err, tc.want) {
				t.Fatalf("UnmarshalBinary = %v, want %v", err, tc.want)
			}
			if parsed.Key.EK != nil || !parsed.Key.KID.IsZero() {
				t.Fatal("a refused payload left a key in the receiver")
			}
		})
	}
}

// TestKeyMaterialRequestIsNotJudgedAsAResponse: each direction's parser
// accepts its own direction and refuses the other one with the op error —
// a request is never refused by a check meant for answers, and vice versa.
func TestKeyMaterialRequestIsNotJudgedAsAResponse(t *testing.T) {
	request, err := KeyMaterialRequest{Kind: domain.LayerKindMLKEM768, Gen: 1}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	key, err := domain.NewLayerPublicKey(domain.LayerKindMLKEM768, 1, testEncapsulationKey(t))
	if err != nil {
		t.Fatal(err)
	}
	response, err := KeyMaterialResponse{Key: key}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var asRequest KeyMaterialRequest
	if err := asRequest.UnmarshalBinary(request); err != nil {
		t.Fatalf("request refused by the request parser: %v", err)
	}
	if err := asRequest.UnmarshalBinary(response); !errors.Is(err, ErrKeyMaterialOpMismatch) {
		t.Fatalf("response through the request parser = %v, want ErrKeyMaterialOpMismatch", err)
	}
	var asResponse KeyMaterialResponse
	if err := asResponse.UnmarshalBinary(response); err != nil {
		t.Fatalf("response refused by the response parser: %v", err)
	}
	if err := asResponse.UnmarshalBinary(request); !errors.Is(err, ErrKeyMaterialOpMismatch) {
		t.Fatalf("request through the response parser = %v, want ErrKeyMaterialOpMismatch", err)
	}
}
