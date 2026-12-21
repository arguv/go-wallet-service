// Command grpcclient is a manual-QA helper: a tiny gRPC client for the
// wallet Ledger service (grpcurl is not available). Dev/loopback use only.
//
//	go run ./manual-qa/grpcclient -svc billing balance <wallet_id>
//	go run ./manual-qa/grpcclient -svc billing transfer <key> <from> <to> <amount_minor> <currency>
//	go run ./manual-qa/grpcclient -svc billing tx <transaction_id>
//	go run ./manual-qa/grpcclient health
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
)

func main() {
	os.Exit(run())
}

func run() int {
	addr := flag.String("addr", "127.0.0.1:9090", "gRPC address")
	svc := flag.String("svc", "billing", "x-service-name (empty: none)")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: grpcclient [-addr a] [-svc s] balance|transfer|tx|health ...")
		return 2
	}
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if *svc != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-service-name", *svc)
	}
	c := ledgerv1.NewLedgerClient(conn)
	var hdr, trl metadata.MD
	opts := []grpc.CallOption{grpc.Header(&hdr), grpc.Trailer(&trl)}
	var resp proto.Message
	switch args[0] {
	case "health":
		resp, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}, opts...)
	case "balance":
		resp, err = c.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: arg(args, 1)}, opts...)
	case "tx":
		resp, err = c.GetTransaction(ctx, &ledgerv1.GetTransactionRequest{TransactionId: arg(args, 1)}, opts...)
	case "transfer":
		amt, perr := strconv.ParseInt(arg(args, 4), 10, 64)
		if perr != nil {
			fmt.Fprintln(os.Stderr, "amount_minor:", perr)
			return 2
		}
		resp, err = c.Transfer(ctx, &ledgerv1.TransferRequest{
			IdempotencyKey: arg(args, 1), FromWalletId: arg(args, 2), ToWalletId: arg(args, 3),
			AmountMinor: amt, Currency: arg(args, 5), Reference: "manual-qa",
		}, opts...)
	default:
		fmt.Fprintln(os.Stderr, "unknown command", args[0])
		return 2
	}
	if err != nil {
		st := status.Convert(err)
		_, _ = fmt.Fprintf(os.Stdout, "ERROR code=%s msg=%q x-error-code=%v x-retry-after-ms=%v x-request-id=%v\n",
			st.Code(), st.Message(), trl.Get("x-error-code"), trl.Get("x-retry-after-ms"), hdr.Get("x-request-id"))
		return 1
	}
	b, _ := protojson.Marshal(resp)
	_, _ = fmt.Fprintf(os.Stdout, "OK %s x-request-id=%v\n", b, hdr.Get("x-request-id"))
	return 0
}

func arg(a []string, i int) string {
	if i < len(a) {
		return a[i]
	}
	return ""
}
