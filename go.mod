module github.com/azhai/goent-libpq

go 1.26.0

require (
	github.com/azhai/goent v0.8.2
	github.com/lib/pq v1.11.2
)

require golang.org/x/text v0.34.0 // indirect

replace github.com/azhai/goent => ../goent
