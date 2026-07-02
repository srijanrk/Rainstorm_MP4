package main

import (
	"mp4/internal/pb"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParseJobConfig(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		expectedOps []*pb.OpConfig
		wantErr     bool
	}{
		{
			name: "Identity (No Arguments)",
			args: []string{
				"1", "3", "identity",
				"input", "output", "true", "false", "100", "80", "120",
			},
			expectedOps: []*pb.OpConfig{
				{ExePath: "identity", ExeArgs: nil},
			},
			wantErr: false,
		},
		{
			name: "Pattern Filter (Multiple Arguments)",
			args: []string{
				"1", "3", "pattern_filter", "--pattern=error", "--case_sensitive=true",
				"input", "output", "true", "false", "100", "80", "120",
			},
			expectedOps: []*pb.OpConfig{
				{ExePath: "pattern_filter", ExeArgs: []string{"--pattern=error", "--case_sensitive=true"}},
			},
			wantErr: false,
		},
		{
			name: "Field Extractor (Complex Arguments)",
			args: []string{
				"1", "3", "field_extractor", "--fields=3", "--delimiter=|",
				"input", "output", "true", "false", "100", "80", "120",
			},
			expectedOps: []*pb.OpConfig{
				{ExePath: "field_extractor", ExeArgs: []string{"--fields=3", "--delimiter=|"}},
			},
			wantErr: false,
		},
		{
			name: "Multi-Stage with Delimiters",
			args: []string{
				"2", "3",
				"pattern_filter", "--pattern=error", "--case_sensitive=false",
				"--",
				"field_extractor", "--fields=2",
				"input", "output", "true", "false", "100", "80", "120",
			},
			expectedOps: []*pb.OpConfig{
				{ExePath: "pattern_filter", ExeArgs: []string{"--pattern=error", "--case_sensitive=false"}},
				{ExePath: "field_extractor", ExeArgs: []string{"--fields=2"}},
			},
			wantErr: false,
		},
		{
			name: "Multi-Stage with Delimiters (Ambiguous Commands)",
			args: []string{
				"2", "3",
				"word_count",
				"--",
				"count_by_column", "--column=0", "--delimiter=,",
				"input", "output", "true", "false", "100", "80", "120",
			},
			expectedOps: []*pb.OpConfig{
				{ExePath: "word_count", ExeArgs: nil},
				{ExePath: "count_by_column", ExeArgs: []string{"--column=0", "--delimiter=,"}},
			},
			wantErr: false,
		},

		{
			name: "Complex Quoted Arguments (Already Split by Shell)",
			args: []string{
				"1", "3", "pattern_filter", "--pattern=log_level=ERROR", "--case_sensitive=false",
				"input", "output", "true", "false", "100", "80", "120",
			},
			expectedOps: []*pb.OpConfig{
				{ExePath: "pattern_filter", ExeArgs: []string{"--pattern=log_level=ERROR", "--case_sensitive=false"}},
			},
			wantErr: false,
		},
		{
			name: "Grep with Spaces (Already Split)",
			args: []string{
				"1", "3", "grep", "--pattern=error message",
				"input", "output", "true", "false", "100", "80", "120",
			},
			expectedOps: []*pb.OpConfig{
				{ExePath: "grep", ExeArgs: []string{"--pattern=error message"}},
			},
			wantErr: false,
		},
		{
			name: "Incorrect Number of Stages",
			args: []string{
				"2", "3", "op1", "input", "output", "true", "false", "100", "80", "120",
			},
			wantErr: true,
		},
		{
			name: "Executable Path Detection (Path with Slashes)",
			args: []string{
				"1", "3", "/bin/custom_op", "--flag",
				"input", "output", "true", "false", "100", "80", "120",
			},
			expectedOps: []*pb.OpConfig{
				{ExePath: "/bin/custom_op", ExeArgs: []string{"--flag"}},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseJobConfig(tt.args)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseJobConfig() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr {
				assert.Equal(t, int32(len(tt.expectedOps)), got.NumStages)
				assert.Equal(t, len(tt.expectedOps), len(got.OpConfigs))
				for i, op := range got.OpConfigs {
					assert.Equal(t, tt.expectedOps[i].ExePath, op.ExePath)
					assert.Equal(t, tt.expectedOps[i].ExeArgs, op.ExeArgs)
				}
				
				// Check basic fixed args are parsed correctly (using values from first test case for simplicity)
				// We assume these are constant across valid test cases based on the input arrays provided
				if len(tt.args) >= 9 {
					assert.Equal(t, "input", got.HydfsSource)
					assert.Equal(t, "output", got.HydfsDest)
					assert.Equal(t, true, got.ExactlyOnce)
				}
			}
		})
	}
}

func TestIsDefiniteExecutablePath(t *testing.T) {
	tests := []struct {
		name string
		args string
		want bool
	}{
		{"Absolute Path", "/bin/grep", true},
		{"Relative Path", "./grep", true},
		{"Relative Path Parent", "../grep", true},
		{"Simple Word", "grep", false},
		{"Flag", "--pattern", false},
		{"File with Extension", "data.txt", false},
		{"Log file", "error.log", false},
		{"Path with Space", "/bin/my grep", false}, // As per our strict rule
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isDefiniteExecutablePath(tt.args); got != tt.want {
				t.Errorf("isDefiniteExecutablePath() = %v, want %v", got, tt.want)
			}
		})
	}
}
