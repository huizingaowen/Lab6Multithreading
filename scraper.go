package main

import (
    "fmt"
    "io"
    "net/http"
    "sync"
)

type FetchResult struct {
    URL        string
    StatusCode int
    Size       int
    Error      error
}

var wg sync.WaitGroup

func worker(id int, jobs <-chan string, results chan<- FetchResult) {
    defer wg.Done()

    for url := range jobs {
        resp, err := http.Get(url)
        if err != nil {
            results <- FetchResult{
                URL:        url,
                StatusCode: 0,
                Size:       0,
                Error:      err,
            }
            continue
        }

        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()

        if readErr != nil {
            results <- FetchResult{
                URL:        url,
                StatusCode: resp.StatusCode,
                Size:       0,
                Error:      readErr,
            }
            continue
        }

        results <- FetchResult{
            URL:        url,
            StatusCode: resp.StatusCode,
            Size:       len(body),
            Error:      nil,
        }
    }
}

func main() {

    urls := []string{
        "https://example.com",
        "https://golang.org",
        "https://uottawa.ca",
        "https://github.com",
        "https://httpbin.org/get",
    }

    numWorkers := 3

    jobs := make(chan string, len(urls))
    results := make(chan FetchResult, len(urls))

    fmt.Println("Fetching URLs concurrently using worker pool...\n")

    for w := 1; w <= numWorkers; w++ {
        wg.Add(1)
        go worker(w, jobs, results)
    }

    for _, url := range urls {
        jobs <- url
    }
    close(jobs)

    wg.Wait()
    close(results)

    for res := range results {
        fmt.Printf("%-25s | Status: %-3d | Size: %-6d bytes",
            res.URL, res.StatusCode, res.Size)

        if res.Error != nil {
            fmt.Printf(" | Error: %v", res.Error)
        }
        fmt.Println()
    }

    fmt.Println("\nScraping complete!")
}
