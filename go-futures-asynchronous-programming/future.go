// Package future provides a Future type that can be used to
// represent a value that will be available in the future.
package future

import (
	"net/rpc"
	"strconv"
	"time"
)

// WeatherDataResult be used in GetWeatherData.
type WeatherDataResult struct {
	Value interface{}
	Err   error
}

// TemperatureRequest represents an RPC request with a station ID
type TemperatureRequest struct {
	StationID string
}

// TemperatureResponse represents an RPC response with the temperature value
type TemperatureResponse struct {
	Temperature float64
}

type Future struct {
	result chan interface{}
}

func NewFuture() *Future {
	return &Future{
		result: make(chan interface{}, 1),
	}
}

func (f *Future) CompleteFuture(res interface{}) {
	f.result <- res
	f.CloseFuture()
}

func (f *Future) GetResult() interface{} {
	return <-f.result
}

func (f *Future) CloseFuture() {
	close(f.result)
}

// Wait waits for the first n futures to return or for the timeout to expire,
// whichever happens first.
func Wait(futures []*Future, n int, timeout time.Duration, filter func(interface{}) bool) ([]interface{}, int) {
	// TODO: Your code here
	results := make([]interface{}, 0) //acepted future results
	val := 0                          //num results that were rejected
	if n > len(futures) {
		n = len(futures)
	}
	done := make(chan interface{}, len(futures))
	for _, f := range futures {
		go func(f *Future) {
			done <- f.GetResult()
		}(f)
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	for len(results) < n {
		select {
		case res := <-done:
			if filter == nil || filter(res) {
				results = append(results, res)
			} else {
				val++
			}
		case <-t.C:
			return results, val
		}
	}
	return results, val
}

// User Defined Function Logic

// GetWeatherData implementation which immediately returns a Future.
func GetWeatherData(client *rpc.Client, id int) *Future {
	// TODO: Your code here
	future := NewFuture()
	go func() {
		tempreq := TemperatureRequest{StationID: strconv.Itoa(id)}
		tempres := TemperatureResponse{}
		err := client.Call("WeatherService.GetTemperature", tempreq, &tempres)
		future.CompleteFuture(WeatherDataResult{
			Value: tempres.Temperature,
			Err:   err,
		})
	}()
	return future
}

// heatWaveWarning is the filter function for the received weatherData.
// Should be used to keep only temperatures > 41 degrees Celsius.
func heatWaveWarning(res interface{}) bool {
	// TODO: Your code here
	val := res.(WeatherDataResult)
	if val.Err != nil {
		return false
	}
	return val.Value.(float64) > 41
}
