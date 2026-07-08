package main

import (
	"log"
	"runtime"
	"sync"
	"time"
)

func worker(workerId int , done <-chan bool,jobStreams <- chan int, wg *sync.WaitGroup){
	currentStartTime := time.Now();
	defer wg.Done();
	for {
		select{
		case <-done:
			log.Printf("worker %d exiting", workerId);
			currentEndTime := time.Now()
			timeTaken := currentEndTime.Sub(currentStartTime);
			log.Printf("worker %d time taken to process jobs %s", workerId, timeTaken);
			return;
		case job := <-jobStreams:
			log.Printf("worker %d processing job %d", workerId, job);
			time.Sleep(660 * time.Microsecond);
		}
	}
}

func main() {
	done := make(chan bool)
	jobStreams := make(chan int)
	var wg sync.WaitGroup;
	numOfWorkers := runtime.NumCPU();
	defer close(done)
	for i := 1; i <= numOfWorkers; i++{
		wg.Add(1);
		go worker(i,done,jobStreams,&wg)
	}


	go func(){
		defer close(jobStreams)
		for i := 1 ; i < 1000000; i++{
			if( i == 900000){
				close(done)
			}
			jobStreams <- i;
		}
	}()
	currentTime := time.Now();
	log.Printf("worker manager started at %s", currentTime);
	wg.Wait();

}