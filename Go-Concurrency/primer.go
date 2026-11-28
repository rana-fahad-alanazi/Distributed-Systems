// Package primer provides practice exercises to get you started with Go programming.
package primer

import (
	"sync"
	"time"
	"bufio"
    "os"
    "strconv"
)

// MaxFromFile should read a file with the given filename, and
// return the max of all line-separated integers in the file.
func MaxFromFile(filename string) (int, error) {
	// TODO: Your code here
	file, error := os.Open(filename)
	if error != nil { return 0, error }
	defer file.Close()
	s := bufio.NewScanner(file)
	max := 0
	for s.Scan() {
		num, error := strconv.Atoi(s.Text())
		if error != nil { return 0, error }
		if num > max { max = num }
	}
	return max, nil
}


// RunConcurrently should run the given function n times concurrently.
func RunConcurrently(n int, f func()) {
	// TODO: Your code here
	for i := 0; i < n; i++ {
		go f()
	}
}

// SafeIncrement should increment the given counter safely using a mutex.
func SafeIncrement(counter *int, mu *sync.Mutex) {
	// TODO: Your code here
	mu.Lock()
	*counter = *counter + 1
	mu.Unlock()
}

// Ticker returns a channel that sends a signal every `d` duration.
func Ticker(d time.Duration) chan struct{} {
	// TODO: Your code here
	channel := make(chan struct{})
	go func() {
		for {
			time.Sleep(d)
			channel <- struct{}{}
		}
	}()
	return channel
}
