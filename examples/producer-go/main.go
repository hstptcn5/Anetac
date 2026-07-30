package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"time"

	_ "modernc.org/sqlite"
)

func main() {
	dbPath := flag.String("db", "./app.db", "SQLite database path")
	eventID := flag.String("event-id", "", "event ID (generated when empty)")
	destination := flag.String("destination", "local-demo", "Anetac destination alias")
	flag.Parse()
	if *eventID == "" {
		*eventID = fmt.Sprintf("evt_%d", time.Now().UTC().UnixNano())
	}
	if err := produce(context.Background(), *dbPath, *eventID, *destination); err != nil {
		fmt.Fprintln(os.Stderr, "producer:", err)
		os.Exit(1)
	}
	fmt.Println(*eventID)
}

func produce(ctx context.Context, path, eventID, destination string) error {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)")
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS orders (
		id TEXT PRIMARY KEY, amount_cents INTEGER NOT NULL, created_at_ms INTEGER NOT NULL
	)`); err != nil {
		return fmt.Errorf("create orders table: %w", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	orderID := "order_" + eventID
	now := time.Now().UTC().UnixMilli()
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO orders(id,amount_cents,created_at_ms) VALUES(?,?,?)`,
		orderID, 1250, now); err != nil {
		return fmt.Errorf("insert order: %w", err)
	}
	payload := fmt.Sprintf(`{"order_id":%q,"amount_cents":1250}`, orderID)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO anetac_outbox(id,topic,destination,payload)
		VALUES(?,?,?,?)`, eventID, "order.created", destination, payload); err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit business transaction: %w", err)
	}
	return nil
}
