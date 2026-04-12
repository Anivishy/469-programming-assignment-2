package main

import (
	"map_reduce/coordinator"
	"os"
)

const M int = 9
const R int = 3

func main() {
	file, err := os.Open("input.txt")
	if err != nil {
		panic("failed to read input file for coordinator")
	}
	defer file.Close()

	coordinator.StartCoordinator(M, R, file)
}
