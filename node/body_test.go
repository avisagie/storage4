package node

import (
	"bytes"
	"errors"
	"io"
	"mime/multipart"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReadBody(t *testing.T) {
	errRead := errors.New("boom")
	for _, tc := range []struct {
		name        string
		body        io.Reader
		limit, hint int64
		want        string
		wantErr     error
	}{
		{"exact", strings.NewReader("hello"), 10, 5, "hello", nil},
		{"shorter than hint", strings.NewReader("hi"), 10, 5, "hi", nil},
		{"empty", strings.NewReader(""), 10, 0, "", nil},
		{"at limit", strings.NewReader("0123456789"), 10, 10, "0123456789", nil},
		{"over limit", strings.NewReader("0123456789x"), 10, 10, "", errTooLarge},
		{"over limit, small hint", strings.NewReader("0123456789x"), 10, 20, "", errTooLarge},
		{"longer than hint", strings.NewReader("abcdef"), 10, 5, "", errBadRequest},
		{"negative hint", strings.NewReader("a"), 10, -3, "", errBadRequest},
		{"read error", io.MultiReader(strings.NewReader("ab"), errReader{errRead}), 10, 5, "", errBadRequest},
	} {
		got, err := readBody(tc.body, tc.limit, tc.hint)
		if !errors.Is(err, tc.wantErr) || string(got) != tc.want {
			t.Errorf("%s: got %q, %v; want %q, %v", tc.name, got, err, tc.want, tc.wantErr)
		}
	}
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

// The buffer is allocated once at the hinted size and never regrown, so a
// request holds what the budget reserved for it.
func TestReadBodyNeverGrows(t *testing.T) {
	const size = 1 << 20
	data := bytes.Repeat([]byte{7}, size)
	got, err := readBody(bytes.NewReader(data), MaxFileSize, size)
	if err != nil || len(got) != size {
		t.Fatalf("len %d, err %v", len(got), err)
	}
	if cap(got) != size+1 {
		t.Fatalf("cap %d, want %d (one allocation of hint+1)", cap(got), size+1)
	}
}

func multipartBody(t *testing.T, meta, file string) (*bytes.Buffer, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if meta != "" {
		w, _ := mw.CreateFormField("metadata")
		io.WriteString(w, meta)
	}
	w, _ := mw.CreateFormField("file")
	io.WriteString(w, file)
	mw.Close()
	return &buf, mw.Boundary()
}

func TestReadMultipartBuffers(t *testing.T) {
	file := strings.Repeat("f", 100000)
	body, boundary := multipartBody(t, "meta", file)
	reserve := int64(body.Len()) + MaxMetadataSize + 1
	meta, got, err := readMultipart(body, boundary, reserve)
	if err != nil || string(meta) != "meta" || string(got) != file {
		t.Fatalf("meta %q file len %d err %v", meta, len(got), err)
	}
	// Both buffers together stay within the reservation.
	if total := int64(cap(meta) + cap(got)); total > reserve+1 {
		t.Fatalf("buffers hold %d bytes, reservation %d", total, reserve)
	}
}

func TestReadMultipartErrors(t *testing.T) {
	body, boundary := multipartBody(t, strings.Repeat("m", MaxMetadataSize+1), "x")
	if _, _, err := readMultipart(body, boundary, 1<<20); !errors.Is(err, errTooLarge) {
		t.Fatalf("oversize metadata: %v", err)
	}
	body, boundary = multipartBody(t, "", "x")
	if meta, file, err := readMultipart(body, boundary, 1<<20); err != nil || meta != nil || string(file) != "x" {
		t.Fatalf("no metadata: %q %q %v", meta, file, err)
	}
}

// A body shorter than its Content-Length (the client went away mid-upload)
// is refused, never stored as a truncated version.
func TestTruncatedBodyIsRefused(t *testing.T) {
	r := newRig(t, 3)
	r.want(r.do("PUT", "/b/bk", nil), 201)
	req := httptest.NewRequest("PUT", "/b/bk/dir/a", bytes.NewReader([]byte("only part")))
	req.ContentLength = 100
	rec := httptest.NewRecorder()
	r.n.Handler().ServeHTTP(rec, req)
	if rec.Code != 400 {
		t.Fatalf("truncated PUT: %d, want 400", rec.Code)
	}
	r.want(r.do("GET", "/b/bk/dir/a", nil), 404)
}
