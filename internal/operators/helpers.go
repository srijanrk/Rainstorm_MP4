package operators

import (
	"encoding/csv"
	"strconv"
	"strings"
)

// ParseFields splits a tuple by delimiter and returns fields
func ParseFields(tuple, delimiter string) []string {
	if delimiter == "" {
		delimiter = ","
	}
	return strings.Split(tuple, delimiter)
}

// JoinFields joins fields with delimiter
func JoinFields(fields []string, delimiter string) string {
	if delimiter == "" {
		delimiter = ","
	}
	return strings.Join(fields, delimiter)
}

// ExtractField extracts a specific field from a tuple
func ExtractField(tuple string, index int, delimiter string) string {
	fields := ParseFields(tuple, delimiter)
	if index < 0 || index >= len(fields) {
		return ""
	}
	return fields[index]
}

// ParseCSVFields parses CSV-formatted tuple
func ParseCSVFields(tuple string) ([]string, error) {
	r := csv.NewReader(strings.NewReader(tuple))
	return r.Read()
}

// ToInt safely converts string to int
func ToInt(s string) (int, error) {
	return strconv.Atoi(s)
}

// ToFloat safely converts string to float
func ToFloat(s string) (float64, error) {
	return strconv.ParseFloat(s, 64)
}

// Contains checks if slice contains value
func Contains(slice []string, value string) bool {
	for _, v := range slice {
		if v == value {
			return true
		}
	}
	return false
}

// MapString applies function to each string in slice
func MapString(slice []string, fn func(string) string) []string {
	result := make([]string, len(slice))
	for i, s := range slice {
		result[i] = fn(s)
	}
	return result
}

// FilterString filters slice based on predicate
func FilterString(slice []string, predicate func(string) bool) []string {
	var result []string
	for _, s := range slice {
		if predicate(s) {
			result = append(result, s)
		}
	}
	return result
}
