package coordinator

import ("os"
		"bufio"
		"fmt"
)

func StartCoordinator(m int, r int, file *os.File) {
	splitFile(m, file)
}

func splitFile (partitions int, file *os.File){
	var line_count int = 0
	var lines_per_partition int = 0

	scanner := bufio.NewScanner(file)
	for scanner.Scan(){
		line_count ++
	}

	if err := scanner.Err(); err != nil {
		panic(fmt.Sprintf("Error while counting lines: %v", err))
	}

	if _, err := file.Seek(0, 0); err != nil {
		panic(fmt.Sprintf("Error rewinding input file: %v", err))
	}

	lines_per_partition = line_count / partitions

	if lines_per_partition == 0 {
		lines_per_partition = 1
	}

	//init scanner that will loop read specific segments and writer that
	// will write to the partitioned file
	partition_scanner := bufio.NewScanner(file)
	var partition_writer *bufio.Writer
	var partition_file *os.File
	var err error
	var completed_partition_count int = 0
	var lines_parsed int = 0

	for partition_scanner.Scan() {
		if partition_writer == nil ||
			(lines_parsed > 0 &&
				completed_partition_count < partitions &&
				(lines_parsed%lines_per_partition) == 0) {

			if completed_partition_count >= partitions {
				break
			}

			if partition_writer != nil {
				if err := partition_writer.Flush(); err != nil {
					panic(fmt.Sprintf("Error flushing partition file #%v: %v", 
							completed_partition_count - 1, err))
				}

				if err := partition_file.Close(); err != nil {
					panic(fmt.Sprintf("Error closing partition file #%v: %v", 
							completed_partition_count - 1, err))
				}
			}

			partition_file_name := fmt.Sprintf("split-%v", completed_partition_count)
			partition_file, err = os.OpenFile(partition_file_name, 
								os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)

			if err != nil{
				panic(fmt.Sprintf("Error init partition file #%v: %v", 
									completed_partition_count, err))
			}
			
			partition_writer = bufio.NewWriter(partition_file)
			completed_partition_count ++
		}

		if _, err := partition_writer.WriteString(partition_scanner.Text() + "\n"); err != nil {
			panic(fmt.Sprintf("Error writing to partition file #%v: %v", 
								completed_partition_count - 1, err))
		}

		lines_parsed ++
	}

	if partition_writer != nil {
		if err := partition_writer.Flush(); err != nil {
			panic(fmt.Sprintf("Error flushing partition file #%v: %v", 
								completed_partition_count - 1, err))
		}

		if err := partition_file.Close(); err != nil {
			panic(fmt.Sprintf("Error closing partition file #%v: %v", 
								completed_partition_count - 1, err))
		}
	}

	if err := partition_scanner.Err(); err != nil {
		panic(fmt.Sprintf("Error while splitting file: %v", err))
	}
}
