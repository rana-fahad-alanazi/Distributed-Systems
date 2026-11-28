package main

import (
	"math"
	"net/rpc"
	"time"
)

// Channel-based aggregator that reports the global average temperature periodically.
//
// Report the average temperature across all k weather stations every averagePeriod
// seconds, and also include how many stations responded successfully, by sending
// [avg, count] to the out channel. The aggregator should terminate upon receiving
// a signal on the quit channel.
//
// Note! To receive credit, channelAggregator must not use mutexes.
func channelAggregator(
	k int,
	averagePeriod float64,
	out chan [2]float64,
	quit chan struct{},
	client *rpc.Client,
) {
	// TODO: Your code here.

	period := time.Duration(averagePeriod * float64(time.Second))

	for {
		vals := make(chan float64, k)
		t := time.NewTimer(period)

		for id := 0; id < k; id++ {
			go func(stationID int) {
				tem, err := GetWeatherData(client, stationID)
				if err == nil {
					vals <- tem
				}
			}(id)
		}

		total := 0.0
		i := 0

	res:
		for {
			select {
			case tem := <-vals:
				total += tem
				i++

			case <-t.C:
				break res

			case <-quit:
				if !t.Stop() {
					select {
					case <-t.C:
					default:
					}
				}
				return
			}
		}

		ave := math.NaN()

		if i > 0 {
			ave = (total / float64(i))
		}
		select {
		case out <- [2]float64{ave, float64(i)}:
		case <-quit:
			return
		}
	}

}
