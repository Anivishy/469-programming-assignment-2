package main

import (
	"map_reduce/coordinator"
	"os"
	"strconv"
)

const M int = 9
const R int = 3
const W int = 3

func main() {
	m := getEnvInt("NUM_MAP_TASKS", M)
	r := getEnvInt("NUM_REDUCE_TASKS", R)
	w := getEnvInt("NUM_WORKERS", W)

	var file *os.File
	var err error
	if os.Getenv("PRE_SPLIT_INPUT") != "1" {
		file, err = os.Open("input.txt")
		if err != nil {
			panic("failed to read input file for coordinator")
		}
		defer file.Close()
	}

	coordinator.StartCoordinator(m, r, w, file)
}

func getEnvInt(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		panic("invalid integer value for " + name)
	}

	return parsed
}
