package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"strconv"

	"github.com/pritishsharma2006/FluxMQ/client"
)

const usage = `Usage: fluxctl COMMAND [flags]

  create-topic  --topic NAME --partitions COUNT
  list-topics
  produce       --topic NAME --value TEXT [--key TEXT] [--partition ID]
  fetch         --topic NAME --partition ID --offset N [--max-records N] [--max-bytes N]
  commit-offset --consumer ID --topic NAME --partition ID --offset N
  get-offset    --consumer ID --topic NAME --partition ID

After any command: --addr HOST:PORT --dial-timeout 5s --request-timeout 10s
Address precedence: --addr, FLUXMQ_ADDR, 127.0.0.1:7101.
Use comma-separated endpoints for bounded failover.
Use fluxctl COMMAND --help for details. Output is JSON with base64 message bytes.
`

type options struct {
	cfg                                              client.Config
	command, topic, consumer, key, value             string
	partition, partitions, offset, records, maxBytes uint64
	hasKey                                           bool
}

// Check SDK argument constraints locally so invalid commands never dial.
var (
	topicName  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	deviceName = regexp.MustCompile(`^(con|prn|aux|nul|com[0-9]|lpt[0-9])$`)
	consumerID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
)

func parse(args []string) (options, string, error) {
	o := options{cfg: client.DefaultConfig(), records: 10}
	o.maxBytes = uint64(o.cfg.MaxResponseSize)
	if len(args) == 0 {
		return o, "", errors.New(usage)
	}
	if args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		if len(args) == 1 {
			return o, usage, nil
		}
		if args[0] != "help" || len(args) != 2 || args[1] == "help" {
			return o, "", errors.New("expected help [COMMAND]")
		}
		args = []string{args[1], "--help"}
	}
	o.command = args[0]
	fs := flag.NewFlagSet(o.command, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	fs.StringVar(&o.cfg.Address, "addr", o.cfg.Address, "broker host:port (overrides FLUXMQ_ADDR)")
	fs.DurationVar(&o.cfg.DialTimeout, "dial-timeout", o.cfg.DialTimeout, "positive connection timeout")
	fs.DurationVar(&o.cfg.RequestTimeout, "request-timeout", o.cfg.RequestTimeout, "positive request timeout")
	number := func(name string, dst *uint64, low, high uint64, desc string) {
		fs.Func(name, desc, func(s string) error {
			n, err := strconv.ParseUint(s, 10, 64)
			if err != nil || n < low || n > high {
				return fmt.Errorf("expected decimal integer in %d..%d", low, high)
			}
			*dst = n
			return nil
		})
	}
	if o.command != "list-topics" {
		fs.StringVar(&o.topic, "topic", "", "required topic name")
	}
	switch o.command {
	case "list-topics":
	case "create-topic":
		number("partitions", &o.partitions, 1, 64, "required partition count (1..64)")
	case "produce", "fetch", "commit-offset", "get-offset":
		desc := "required partition ID (0..63)"
		if o.command == "produce" {
			desc = "partition ID (0..63, default automatic)"
		}
		number("partition", &o.partition, 0, 63, desc)
		if o.command == "fetch" || o.command == "commit-offset" {
			number("offset", &o.offset, 0, math.MaxUint64, "required next offset (zero allowed)")
		}
		switch o.command {
		case "produce":
			fs.StringVar(&o.key, "key", "", "optional key (use --key= for empty)")
			fs.StringVar(&o.value, "value", "", "required message (use --value= for empty)")
		case "fetch":
			number("max-records", &o.records, 1, 1024, "record limit (1..1024, default 10)")
			number("max-bytes", &o.maxBytes, 1, math.MaxUint32, fmt.Sprintf("whole response byte limit (default and SDK cap %d)", o.maxBytes))
		default:
			fs.StringVar(&o.consumer, "consumer", "", "required consumer identity")
		}
	default:
		return o, "", fmt.Errorf("unknown command %q, see fluxctl --help", o.command)
	}
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) && fs.NArg() == 0 {
			var buf bytes.Buffer
			fmt.Fprintf(&buf, "Usage: fluxctl %s [flags]\n", o.command)
			fs.SetOutput(&buf)
			fs.PrintDefaults()
			return o, buf.String(), nil
		}
		if errors.Is(err, flag.ErrHelp) {
			return o, "", fmt.Errorf("unexpected argument after help %q", fs.Arg(0))
		}
		return o, "", err
	}
	if fs.NArg() != 0 {
		return o, "", fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	seen := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { seen[f.Name] = true })
	if addr := os.Getenv("FLUXMQ_ADDR"); addr != "" && !seen["addr"] {
		o.cfg.Address = addr
	}
	if o.command == "produce" && !seen["partition"] {
		o.partition = uint64(client.AutoPartition)
		seen["partition"] = true
	}
	for _, name := range []string{"topic", "partitions", "consumer", "partition", "offset", "value"} {
		if fs.Lookup(name) != nil && !seen[name] {
			return o, "", fmt.Errorf("missing --%s", name)
		}
	}
	if seen["topic"] && (!topicName.MatchString(o.topic) || deviceName.MatchString(o.topic)) {
		return o, "", errors.New("invalid --topic")
	}
	if seen["consumer"] && !consumerID.MatchString(o.consumer) {
		return o, "", errors.New("invalid --consumer")
	}
	if int64(len(o.key)) > o.cfg.MaxKeySize || int64(len(o.value)) > o.cfg.MaxValueSize {
		return o, "", errors.New("key or value exceeds SDK size limit")
	}
	o.hasKey = seen["key"]
	return o, "", nil
}
