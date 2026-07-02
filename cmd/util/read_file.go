// Command-line utility to read a file line by line and print each line.
// Usage: go run cmd/util/read_file.go -filepath=<path-to-file>

package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
)

func main() {
	filepath := flag.String("filepath", "", "Path to the file to read")
	flag.Parse()

	if *filepath == "" {
		fmt.Fprintln(os.Stderr, "Error: -filepath flag is required")
		os.Exit(1)
	}

	file, err := os.Open(*filepath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening file: %v\n", err)
		os.Exit(1)
	}
	defer file.Close()

scanner := bufio.NewScanner(file)
lineNum := 1
for scanner.Scan() {
fmt.Printf("%d: %s\n", lineNum, scanner.Text())
lineNum++
}

	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "Error reading file: %v\n", err)
		os.Exit(1)
	}
}
