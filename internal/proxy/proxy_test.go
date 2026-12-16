package proxy

import (
	"strings"
	"testing"
)

func TestModelOf(t *testing.T) {
	const (
		notObject = "must be a JSON object"
		required  = "is required"
		notString = "must be a string"
		twice     = "more than one"
	)
	cases := map[string]struct {
		body    string
		want    string // the model
		wantErr string
	}{
		"plain":              {body: `{"model":"a"}`, want: "a"},
		"after other values": {body: `{"x":[1,{"y":null}],"model":"a","z":true}`, want: "a"},
		"white space":        {body: " \n{ \"model\" : \"a\" }\r\n ", want: "a"},
		"escaped key":        {body: `{"mod\u0065l":"a"}`, want: "a"},
		"escaped value":      {body: `{"model":"vendor\/a"}`, want: "vendor/a"},
		"nested only":        {body: `{"x":{"model":"b"}}`, wantErr: required},
		"nested and top":     {body: `{"x":{"model":"b"},"model":"a","y":[{"model":"c"}]}`, want: "a"},
		"other case ignored": {body: `{"Model":"b","model":"a","MODEL":"c"}`, want: "a"},
		"other case only":    {body: `{"Model":"a"}`, wantErr: required},

		"empty":              {body: ``, wantErr: notObject},
		"not JSON":           {body: `model=a`, wantErr: notObject},
		"cut off":            {body: `{"model":"a",`, wantErr: notObject},
		"trailing object":    {body: `{"model":"a"}{}`, wantErr: notObject},
		"trailing text":      {body: `{"model":"a"}x`, wantErr: notObject},
		"trailing brace":     {body: `{"model":"a"}}`, wantErr: notObject},
		"byte order mark":    {body: "\xef\xbb\xbf" + `{"model":"a"}`, wantErr: notObject},
		"array":              {body: `[{"model":"a"}]`, wantErr: notObject},
		"string":             {body: `"a"`, wantErr: notObject},
		"null":               {body: `null`, wantErr: notObject},
		"no members":         {body: `{}`, wantErr: required},
		"empty model":        {body: `{"model":""}`, wantErr: required},
		"null model":         {body: `{"model":null}`, wantErr: required},
		"number":             {body: `{"model":1}`, wantErr: notString},
		"boolean":            {body: `{"model":true}`, wantErr: notString},
		"list":               {body: `{"model":["a"]}`, wantErr: notString},
		"object":             {body: `{"model":{"model":"a"}}`, wantErr: notString},
		"duplicate":          {body: `{"model":"a","model":"b"}`, wantErr: twice},
		"same duplicate":     {body: `{"model":"a","model":"a"}`, wantErr: twice},
		"escaped duplicate":  {body: `{"model":"a","mod\u0065l":"b"}`, wantErr: twice},
		"duplicate after ''": {body: `{"model":"","model":"b"}`, wantErr: twice},
		"duplicate null":     {body: `{"model":"a","model":null}`, wantErr: twice},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := modelOf([]byte(tc.body))
			switch {
			case tc.wantErr == "" && (err != nil || got != tc.want):
				t.Errorf("modelOf(%q) = %q, %v; want %q", tc.body, got, err, tc.want)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr) || got != ""):
				t.Errorf("modelOf(%q) = %q, %v; want an error with %q", tc.body, got, err, tc.wantErr)
			}
		})
	}
}

func TestModelGone(t *testing.T) {
	cases := map[string]struct {
		body string
		want bool
	}{
		"unloaded as string":    {`{"error":"Model unloaded."}`, true},
		"unloaded as object":    {`{"error":{"message":"Model unloaded.","type":"x"}}`, true},
		"load failed as string": {`{"error":"Failed to load model \"a\". Error: out of memory"}`, true},
		"load failed as object": {`{"error":{"message":"Failed to load model"}}`, true},

		"other message":        {`{"error":"context length exceeded"}`, false},
		"other object message": {`{"error":{"message":"context length exceeded"}}`, false},
		"only part of it":      {`{"error":"The prompt said: Model unloaded."}`, false},
		"number":               {`{"error":7}`, false},
		"list":                 {`{"error":["Model unloaded."]}`, false},
		"message not a string": {`{"error":{"message":7}}`, false},
		"object without one":   {`{"error":{}}`, false},
		"null":                 {`{"error":null}`, false},
		"no error":             {`{"message":"Model unloaded."}`, false},
		"not an object":        {`"Model unloaded."`, false},
		"not JSON":             {`Model unloaded.`, false},
		"empty":                {``, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := modelGone([]byte(tc.body)); got != tc.want {
				t.Errorf("modelGone(%q) = %v, want %v", tc.body, got, tc.want)
			}
		})
	}
}

func TestBudget(t *testing.T) {
	b := budget{max: 10}
	if !b.reserve(6) || b.reserve(5) || b.held() != 6 {
		t.Fatalf("held %d, want the second reservation refused", b.held())
	}
	if !b.reserve(4) || !b.reserve(0) || b.reserve(1) {
		t.Fatalf("held %d, want it filled exactly", b.held())
	}
	b.release(10)
	if b.held() != 0 || !b.reserve(10) {
		t.Fatalf("held %d, want all of it back", b.held())
	}
}
