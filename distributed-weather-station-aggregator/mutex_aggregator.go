package main

import (
	"math"
	"net/rpc"
	"sync"
	"time"
)

// Mutex-based aggregator that reports the global average temperature periodically.
//
// Report the average temperature across all k weather stations every averagePeriod
// seconds, and also include how many stations responded successfully, by sending
// [avg, count] to the out channel. The aggregator should terminate upon receiving
// a signal on the quit channel.
//
// Note! To receive credit, mutexAggregator must implement a mutex-based solution.
func mutexAggregator(
	k int,
	averagePeriod float64,
	out chan [2]float64,
	quit chan struct{},
	client *rpc.Client,
) {
	// TODO: Your code here.
	period := time.Duration(averagePeriod * float64(time.Second))
	for {
		var mu sync.Mutex
		total := 0.0
		i := 0
		val := false
		o := time.Now().Add(period)
		t := time.NewTimer(period)
		for id := 0; id < k; id++ {
			go func(stationID int) {
				tem, err := GetWeatherData(client, stationID)
				if err != nil {
					return
				}

				mu.Lock()
				if !val && time.Now().Before(o) {
					total += tem
					i++
				}
				mu.Unlock()
			}(id)
		}
		select {
		case <-t.C:
			mu.Lock()
			val = true
			totalval := total
			vali := i
			mu.Unlock()
			ave := math.NaN()
			if vali > 0 {
				ave = (totalval / float64(vali))
			}
			select {
			case out <- [2]float64{ave, float64(vali)}:
			case <-quit:
				return
			}
		case <-quit:
			if !t.Stop() {
				select {
				case <-t.C:
				default:
				}
			}
			mu.Lock()
			val = true
			mu.Unlock()
			return
		}
	}
}
