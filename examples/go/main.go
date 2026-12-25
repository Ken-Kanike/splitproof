// This program takes the next number of a sequence, such as the number of an
// invoice. Any number of copies can run at the same time on different machines,
// and no two of them get the same number.
//
//	scripts/cluster.sh start
//	go run ./examples/go invoice
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/Ken-Kanike/splitproof/client"
)

func main() {
	servers := flag.String("servers", "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003", "URLs of the servers")
	flag.Parse()
	name := flag.Arg(0)
	if name == "" {
		log.Fatal("give the name of a sequence, such as: invoice")
	}
	db, err := client.New(client.Config{Servers: strings.Split(*servers, ",")})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	n, err := next(ctx, db, "sequence/"+name)
	switch {
	case errors.Is(err, client.ErrUnknown):
		// The number may be taken now. Leaving a gap is safe, and using it is not.
		log.Fatal("nobody knows whether a number was taken; run this again to get another one: ", err)
	case err != nil:
		log.Fatal(err)
	}
	fmt.Println(n)
}

// next raises a counter by one and returns its new value.
func next(ctx context.Context, db *client.Client, key string) (int, error) {
	value, ok, err := db.Get(ctx, key)
	if err != nil {
		return 0, err
	}
	expect := &value
	if !ok {
		expect = nil
	}
	for {
		n := 0
		if expect != nil {
			if n, err = strconv.Atoi(*expect); err != nil {
				return 0, fmt.Errorf("%s does not hold a number: %w", key, err)
			}
		}
		swapped, current, err := db.CompareAndSwap(ctx, key, expect, strconv.Itoa(n+1))
		if err != nil {
			return 0, err
		}
		if swapped {
			return n + 1, nil
		}
		expect = current // somebody else was faster
	}
}
