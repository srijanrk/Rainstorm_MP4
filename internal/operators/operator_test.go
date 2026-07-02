package operators

import (
	"strings"
	"testing"
)

func TestParseFields(t *testing.T) {
	tests := []struct {
		input      string
		delimiter  string
		expected   []string
	}{
		{"a,b,c", ",", []string{"a", "b", "c"}},
		{"a|b|c", "|", []string{"a", "b", "c"}},
		{"a,b,c", "", []string{"a", "b", "c"}},
		{"single", ",", []string{"single"}},
		{"", ",", []string{""}},
	}

	for _, test := range tests {
		result := ParseFields(test.input, test.delimiter)
		if len(result) != len(test.expected) {
			t.Errorf("ParseFields(%q, %q) = %v, want %v", test.input, test.delimiter, result, test.expected)
			continue
		}
		for i, val := range result {
			if val != test.expected[i] {
				t.Errorf("ParseFields(%q, %q)[%d] = %q, want %q", test.input, test.delimiter, i, val, test.expected[i])
			}
		}
	}
}

func TestJoinFields(t *testing.T) {
	tests := []struct {
		fields     []string
		delimiter  string
		expected   string
	}{
		{[]string{"a", "b", "c"}, ",", "a,b,c"},
		{[]string{"a", "b", "c"}, "|", "a|b|c"},
		{[]string{"a", "b", "c"}, "", "a,b,c"},
		{[]string{"single"}, ",", "single"},
		{[]string{""}, ",", ""},
	}

	for _, test := range tests {
		result := JoinFields(test.fields, test.delimiter)
		if result != test.expected {
			t.Errorf("JoinFields(%v, %q) = %q, want %q", test.fields, test.delimiter, result, test.expected)
		}
	}
}

func TestExtractField(t *testing.T) {
	tests := []struct {
		input      string
		index      int
		delimiter  string
		expected   string
	}{
		{"a,b,c", 0, ",", "a"},
		{"a,b,c", 1, ",", "b"},
		{"a,b,c", 2, ",", "c"},
		{"a,b,c", 3, ",", ""},
		{"a,b,c", -1, ",", ""},
		{"single", 0, ",", "single"},
		{"", 0, ",", ""},
	}

	for _, test := range tests {
		result := ExtractField(test.input, test.index, test.delimiter)
		if result != test.expected {
			t.Errorf("ExtractField(%q, %d, %q) = %q, want %q", test.input, test.index, test.delimiter, result, test.expected)
		}
	}
}

func TestToInt(t *testing.T) {
	tests := []struct {
		input      string
		expected   int
		shouldErr  bool
	}{
		{"123", 123, false},
		{"-456", -456, false},
		{"abc", 0, true},
		{"12.5", 0, true},
		{"", 0, true},
	}

	for _, test := range tests {
		result, err := ToInt(test.input)
		if test.shouldErr {
			if err == nil {
				t.Errorf("ToInt(%q) should have errored", test.input)
			}
		} else {
			if err != nil {
				t.Errorf("ToInt(%q) should not have errored: %v", test.input, err)
			} else if result != test.expected {
				t.Errorf("ToInt(%q) = %d, want %d", test.input, result, test.expected)
			}
		}
	}
}

func TestToFloat(t *testing.T) {
	tests := []struct {
		input      string
		expected   float64
		shouldErr  bool
	}{
		{"123.45", 123.45, false},
		{"-456.78", -456.78, false},
		{"123", 123.0, false},
		{"abc", 0.0, true},
		{"", 0.0, true},
	}

	for _, test := range tests {
		result, err := ToFloat(test.input)
		if test.shouldErr {
			if err == nil {
				t.Errorf("ToFloat(%q) should have errored", test.input)
			}
		} else {
			if err != nil {
				t.Errorf("ToFloat(%q) should not have errored: %v", test.input, err)
			} else if result != test.expected {
				t.Errorf("ToFloat(%q) = %f, want %f", test.input, result, test.expected)
			}
		}
	}
}

func TestContains(t *testing.T) {
	tests := []struct {
		slice      []string
		value      string
		expected   bool
	}{
		{[]string{"a", "b", "c"}, "b", true},
		{[]string{"a", "b", "c"}, "d", false},
		{[]string{}, "a", false},
		{[]string{"a"}, "a", true},
		{[]string{"a"}, "b", false},
	}

	for _, test := range tests {
		result := Contains(test.slice, test.value)
		if result != test.expected {
			t.Errorf("Contains(%v, %q) = %t, want %t", test.slice, test.value, result, test.expected)
		}
	}
}

func TestMapString(t *testing.T) {
	input := []string{"a", "b", "c"}
	expected := []string{"A", "B", "C"}
	
	result := MapString(input, strings.ToUpper)
	if len(result) != len(expected) {
		t.Errorf("MapString length mismatch: got %d, want %d", len(result), len(expected))
		return
	}
	
	for i, val := range result {
		if val != expected[i] {
			t.Errorf("MapString(%v)[%d] = %q, want %q", input, i, val, expected[i])
		}
	}
}

func TestFilterString(t *testing.T) {
	input := []string{"apple", "banana", "cherry", "date"}
	expected := []string{"banana", "cherry"}
	
	result := FilterString(input, func(s string) bool {
		return len(s) >= 6
	})
	
	if len(result) != len(expected) {
		t.Errorf("FilterString length mismatch: got %d, want %d", len(result), len(expected))
		return
	}
	
	for i, val := range result {
		if val != expected[i] {
			t.Errorf("FilterString(%v)[%d] = %q, want %q", input, i, val, expected[i])
		}
	}
}
