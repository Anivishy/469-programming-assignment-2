package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const defaultChunkSizeMB = 64

func main() {
	inputPath := flag.String("input", "", "path to the source input file")
	outputDir := flag.String("output", "docker-data", "directory to place generated worker data")
	numWorkers := flag.Int("workers", 4, "number of worker containers")
	numReducers := flag.Int("reducers", 4, "number of reducers")
	chunkSizeMB := flag.Int("chunk-mb", defaultChunkSizeMB, "maximum chunk size in MB")
	flag.Parse()

	if *inputPath == "" {
		fmt.Fprintln(os.Stderr, "missing required -input flag")
		os.Exit(1)
	}

	if *numWorkers < 1 {
		fmt.Fprintln(os.Stderr, "workers must be greater than zero")
		os.Exit(1)
	}

	if *numReducers < 1 {
		fmt.Fprintln(os.Stderr, "reducers must be greater than zero")
		os.Exit(1)
	}

	if err := os.MkdirAll(*outputDir, 0755); err != nil {
		fmt.Fprintf(os.Stderr, "failed to create output directory: %v\n", err)
		os.Exit(1)
	}

	for workerID := 1; workerID <= *numWorkers; workerID++ {
		if err := os.MkdirAll(filepath.Join(*outputDir, fmt.Sprintf("worker-%d", workerID)), 0755); err != nil {
			fmt.Fprintf(os.Stderr, "failed to create worker directory: %v\n", err)
			os.Exit(1)
		}
	}

	numSplits, err := splitIntoWorkerDirs(*inputPath, *outputDir, *numWorkers, int64(*chunkSizeMB)*1024*1024)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to prepare docker input: %v\n", err)
		os.Exit(1)
	}

	envPath := filepath.Join(*outputDir, "docker.env")
	envContents := fmt.Sprintf("NUM_MAP_TASKS=%d\nNUM_REDUCE_TASKS=%d\nNUM_WORKERS=%d\n", numSplits, *numReducers, *numWorkers)
	if err := os.WriteFile(envPath, []byte(envContents), 0644); err != nil {
		fmt.Fprintf(os.Stderr, "failed to write docker env file: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Prepared %d splits across %d workers in %s\n", numSplits, *numWorkers, *outputDir)
}

func splitIntoWorkerDirs(inputPath string, outputDir string, numWorkers int, chunkSize int64) (int, error) {
	inputFile, err := os.Open(inputPath)
	if err != nil {
		return 0, err
	}
	defer inputFile.Close()

	reader := bufio.NewReader(inputFile)
	splitIndex := 0
	var currentFile *os.File
	var currentSize int64

	closeCurrent := func() error {
		if currentFile == nil {
			return nil
		}
		err := currentFile.Close()
		currentFile = nil
		currentSize = 0
		return err
	}

	openNext := func() error {
		workerID := (splitIndex % numWorkers) + 1
		filePath := filepath.Join(outputDir, fmt.Sprintf("worker-%d", workerID), fmt.Sprintf("split-%d", splitIndex))
		currentFile, err = os.Create(filePath)
		return err
	}

	for {
		line, err := reader.ReadString('\n')
		if err != nil && err != io.EOF {
			return 0, err
		}

		if currentFile == nil {
			if err := openNext(); err != nil {
				return 0, err
			}
		}

		if len(line) > 0 {
			lineBytes := int64(len(line))
			if currentSize > 0 && currentSize+lineBytes > chunkSize {
				if err := closeCurrent(); err != nil {
					return 0, err
				}
				splitIndex++
				if err := openNext(); err != nil {
					return 0, err
				}
			}

			if _, writeErr := currentFile.WriteString(line); writeErr != nil {
				return 0, writeErr
			}
			currentSize += lineBytes
		}

		if err == io.EOF {
			break
		}
	}

	if currentFile != nil {
		if err := closeCurrent(); err != nil {
			return 0, err
		}
		splitIndex++
	}

	return splitIndex, nil
}
